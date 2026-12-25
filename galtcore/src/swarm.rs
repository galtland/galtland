// SPDX-License-Identifier: AGPL-3.0-only

//! Where a node sits in the tree: which node it takes the stream from, and which it serves.
//!
//! [`Swarm`] is told what happened and when, and answers with [`Action`]s. It trusts no claim with more than its own
//! efficiency: whatever peers say about their path, capacity or candidates, only new verified frames keep a parent.

use std::collections::BTreeMap;
use std::mem;
use std::net::SocketAddr;

use crate::id::PeerId;
use crate::link::Candidate;
use crate::peers::PeerSet;
use crate::random::Random;
use crate::receive::Violation;
use crate::wire::{Ask, MAX_NAMED, MAX_PATH, Notice, NoticeKind};

#[cfg(test)]
mod tests;

/// Milliseconds on a clock that never goes back.
pub type Millis = u64;

/// How often a node has to tell its children and standbys that it is there.
pub const HEARTBEAT: Millis = 200;

/// A parent that sent nothing at all for this long has vanished.
const SILENT: Millis = 600;
/// A parent that brought no new frame for this long is of no use, whatever else it sends. Longer than it takes the
/// child of a vanished node to recover, so that its own children stay with it.
const STARVED: Millis = 1_200;
/// Extra time for a parent that said the stream starts later.
const LATER: Millis = 1_500;
/// A node that got no new frame for this long takes nobody in.
const FRESH: Millis = 500;
/// A standby that sent nothing for this long is replaced.
const STANDBY_SILENT: Millis = 1_000;
/// How many a node keeps. With one, a hostile standby costs a whole search just when there is no time for it.
const STANDBYS: usize = 2;
/// How many it lets others keep here. Far more than turn up when every node keeps that many.
const MAX_STANDBYS: usize = 32;
/// How long to wait for an answer, with and without a connection to set up first.
const CONNECT: Millis = 1_500;
const ANSWER: Millis = 700;
/// A standby that has the stream this much further than this node, without a hole, for so long makes the better parent.
/// So a parent that is late or keeps some frames back is left, but not when everyone is late: moving makes that worse.
const AHEAD_US: u64 = 1_000_000;
const AHEAD_FOR: Millis = 1_000;
/// How long the old parent stays as a fallback after such a move: until the new one has served this long, or has
/// shown that it lied. The old one is short of upload, so no longer than that.
const TRIAL: Millis = 1_000;
const TRIAL_MAX: Millis = 3_000;
/// How long a refusal, and a failure at first, keep a node from being asked again.
const REFUSED: Millis = 500;
const FAILED: Millis = 1_000;
const FAILED_MAX: Millis = 60_000;
/// Taking a child and then sending it nothing counts as this many failures.
const BROKEN_PROMISE: u32 = 4;
/// The publisher is the last resort, so it is asked again sooner.
const FAILED_ROOT_MAX: Millis = 8_000;
/// A parent that served this long starts over with a clean record.
const PROVEN: Millis = 10_000;
/// How long a peer that did not help may be reported to the one that referred to it, by a node that has had no new
/// frame for so long.
const ACCUSABLE: Millis = 10_000;
const DESPERATE: Millis = 5_000;
/// How long to insist on the node a parent said to move to, and how often to ask. It may not know yet that it has
/// the stream to give.
const HANDOVER: Millis = 1_000;
const HANDOVER_RETRY: Millis = 200;
/// How long a slot is held for a displaced child.
const EXPECTED: Millis = 2_000;
/// How long the previous parent may take to finish after a planned move.
const FAREWELL: Millis = 5_000;
/// The longest pause between searches for a standby.
const SEARCH_MAX: Millis = 8_000;

/// A connection this node opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ParentId(pub u64);

/// A connection another node opened. The caller numbers them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChildId(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Open a connection and send the request.
    Connect {
        session: ParentId,
        to: Candidate,
        ask: Ask,
    },
    /// Subscribe over an open connection.
    Subscribe { session: ParentId, ask: Ask },
    /// Close a connection this node opened.
    Leave(ParentId),
    /// Send the notice.
    Notify(ChildId, Notice),
    /// Send the notice and then the stream. With `replacing`, start with a group the other child will not get.
    Serve {
        child: ChildId,
        notice: Notice,
        replacing: Option<ChildId>,
    },
    /// Close a connection another node opened.
    Drop(ChildId),
}

/// The tree seen from one node.
pub struct Swarm {
    me: PeerId,
    slots: u8,
    barred: PeerSet,
    random: Random,
    children: BTreeMap<ChildId, Child>,
    /// Peers that had another one replaced by accusing it. Each may do so once.
    accusers: PeerSet,
    /// The child this node displaced. A slot is held for it until then.
    expected: Option<(PeerId, Millis)>,
    /// `None` for the publisher.
    up: Option<Up>,
    actions: Vec<Action>,
}

struct Child {
    peer: PeerId,
    addr: SocketAddr,
    slots: u8,
    role: Role,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Served,
    /// Gets the last groups before its slot goes to the other child.
    Leaving(ChildId),
    Standby,
}

/// The side towards the publisher.
struct Up {
    root: Candidate,
    next_session: u64,
    parent: Option<Parent>,
    /// The parent before the last move, and until when it stays.
    former: Option<(Parent, Millis)>,
    standbys: Vec<Peer>,
    asking: Option<Asking>,
    /// Where the parent told this node to move, and until when it keeps sending meanwhile.
    handover: Option<(Candidate, Millis)>,
    /// Search stack: the nodes referred last are tried first.
    untried: Vec<Candidate>,
    records: BTreeMap<PeerId, Record>,
    started: Option<Millis>,
    last_new: Millis,
    /// Publisher's time up to which this node has the stream without a hole.
    complete_us: u64,
    search_at: Millis,
    search_pause: Millis,
    root_unknown: bool,
}

struct Peer {
    session: ParentId,
    peer: PeerId,
    path: Vec<PeerId>,
    heard: Millis,
    /// Since when this node, as a standby, is far enough ahead.
    ahead_since: Option<Millis>,
    /// The same for that node, as it says.
    complete_us: u64,
}

struct Parent {
    link: Peer,
    /// New frames are due from this moment on.
    since: Millis,
    leaving: bool,
    /// When it last brought a new frame.
    brought: Option<Millis>,
}

struct Asking {
    link: Peer,
    subscribe: bool,
    /// Whether the present parent would do.
    is_upgrade: bool,
    deadline: Millis,
}

/// What this node remembers about another that did not serve it.
#[derive(Default)]
struct Record {
    failures: u32,
    failed_at: Option<Millis>,
    refused_at: Option<Millis>,
    /// Whom it named when it refused.
    named: Vec<PeerId>,
    avoid_until: Millis,
}

impl Swarm {
    /// `root` is the publisher, or `None` if this node is it. `seed` only has to differ between nodes.
    pub fn new(me: PeerId, root: Option<Candidate>, slots: u8, seed: u64) -> Self {
        Self {
            me,
            slots,
            barred: PeerSet::default(),
            random: Random(seed),
            children: BTreeMap::new(),
            accusers: PeerSet::default(),
            expected: None,
            up: root.map(|root| Up {
                root,
                next_session: 0,
                parent: None,
                former: None,
                standbys: Vec::new(),
                asking: None,
                handover: None,
                untried: Vec::new(),
                records: BTreeMap::new(),
                started: None,
                last_new: 0,
                complete_us: 0,
                search_at: 0,
                search_pause: REFUSED,
                root_unknown: false,
            }),
            actions: Vec::new(),
        }
    }

    /// Ends every connection with the peer, whoever opened it, and has nothing to do with it again.
    pub fn bar(&mut self, peer: PeerId) {
        self.barred.insert(peer);
        let children = self.children.iter();
        let children = children.filter(|(_, child)| child.peer == peer);
        for child in children.map(|(id, _)| *id).collect::<Vec<_>>() {
            self.children.remove(&child);
            self.actions.push(Action::Drop(child));
        }
        let Some(up) = &mut self.up else { return };
        let parent = up.parent.take_if(|parent| parent.link.peer == peer);
        let standbys = up.standbys.extract_if(.., |standby| standby.peer == peer);
        let asking = up.asking.take_if(|asking| asking.link.peer == peer);
        let former = up.former.take_if(|(former, _)| former.link.peer == peer);
        let parents = parent.into_iter().chain(former.map(|(former, _)| former));
        let links = parents.map(|parent| parent.link);
        let links = links
            .chain(standbys)
            .chain(asking.map(|asking| asking.link));
        self.actions
            .extend(links.map(|link| Action::Leave(link.session)));
    }

    pub fn is_barred(&self, peer: &PeerId) -> bool {
        self.barred.contains(peer)
    }

    /// Nodes from the publisher to this one, as far as it was told.
    pub fn path(&self) -> Vec<PeerId> {
        let above = self.up.as_ref().and_then(|up| up.parent.as_ref());
        let above = above.map_or(&[][..], |parent| &parent.link.path);
        [above, &[self.me]].concat()
    }

    pub fn parent(&self) -> Option<PeerId> {
        Some(self.up.as_ref()?.parent.as_ref()?.link.peer)
    }

    /// Whether no node is left to ask, now or later.
    pub fn is_stuck(&self) -> bool {
        self.up.as_ref().is_some_and(|up| {
            (up.root_unknown || self.barred.contains(&up.root.peer))
                && up.parent.is_none()
                && up.asking.is_none()
                && up.standbys.is_empty()
                && up.untried.is_empty()
        })
    }

    /// Whether the publisher does not know the broadcast.
    pub fn is_unknown(&self) -> bool {
        self.up.as_ref().is_some_and(|up| up.root_unknown)
    }

    /// Decides what is due. Call it after every event, and often enough in between to notice silence.
    pub fn poll(&mut self, now: Millis) -> Vec<Action> {
        self.tend_parent(now);
        // Standbys count on a free slot and a live stream here.
        if self.free_slots() == 0 || self.needs_parent(now) {
            let standbys = self.with_role(Role::Standby);
            for child in standbys {
                let notice = self.refusal(self.children[&child].peer);
                self.children.remove(&child);
                self.actions.push(Action::Notify(child, notice));
            }
        }
        mem::take(&mut self.actions)
    }

    fn free_slots(&self) -> usize {
        let takes_slot = |child: &&Child| match child.role {
            Role::Served => true,
            // Until then the two share one. If the other is gone already, this one still has it.
            Role::Leaving(successor) => !self.children.contains_key(&successor),
            Role::Standby => false,
        };
        let taken = self.children.values().filter(takes_slot).count();
        usize::from(self.slots).saturating_sub(taken)
    }

    fn with_role(&self, role: Role) -> Vec<ChildId> {
        let children = self.children.iter();
        children
            .filter(|(_, child)| child.role == role)
            .map(|(id, _)| *id)
            .collect()
    }
}

/// The side away from the publisher.
impl Swarm {
    pub fn request(&mut self, id: ChildId, peer: PeerId, addr: SocketAddr, ask: &Ask, now: Millis) {
        self.children.remove(&id);
        if !self.is_live(now) || self.path().contains(&peer) {
            let notice = Notice {
                candidates: Vec::new(),
                ..self.refusal(peer)
            };
            return self.actions.push(Action::Notify(id, notice));
        }
        if ask.subscribe {
            // The peer is back on a new connection, so the old one is dead or pointless.
            for old in self.with_role(Role::Served) {
                if self.children[&old].peer == peer {
                    self.children.remove(&old);
                    self.actions.push(Action::Drop(old));
                }
            }
        }
        self.expected
            .take_if(|(expected, until)| *expected == peer || now > *until);
        let free = self
            .free_slots()
            .saturating_sub(self.expected.is_some().into());
        let replacing = match ask.subscribe {
            true if free == 0 && self.has_frames(now) => self.victim(peer, ask),
            _ => None,
        };
        let standbys = self.with_role(Role::Standby).len();
        let role = match ask.subscribe {
            true if free > 0 || replacing.is_some() => Role::Served,
            false if free > 0 && standbys < MAX_STANDBYS => Role::Standby,
            _ => {
                let notice = self.refusal(peer);
                return self.actions.push(Action::Notify(id, notice));
            }
        };
        let kind = match (role, replacing) {
            (Role::Standby, _) => NoticeKind::Ready,
            (_, None) => NoticeKind::Accepted,
            (_, Some(_)) => NoticeKind::AcceptedLater,
        };
        let displaced = replacing.map(|old| &self.children[&old]);
        let displaced = displaced.map(|old| Candidate {
            peer: old.peer,
            addrs: vec![old.addr],
        });
        let notice = Notice {
            kind,
            path: self.path(),
            candidates: displaced.map_or_else(|| self.referrals(peer), |old| vec![old]),
            complete_us: 0,
        };
        self.actions.push(match role {
            Role::Standby => Action::Notify(id, notice),
            _ => Action::Serve {
                child: id,
                notice,
                replacing,
            },
        });
        if let Some(old) = replacing.and_then(|old| self.children.get_mut(&old)) {
            old.role = Role::Leaving(id);
        }
        if let Some(old) = replacing {
            let newcomer = Candidate {
                peer,
                addrs: vec![addr],
            };
            let notice = Notice {
                kind: NoticeKind::Move,
                path: self.path(),
                candidates: vec![newcomer],
                complete_us: 0,
            };
            self.actions.push(Action::Notify(old, notice));
        }
        let child = Child {
            peer,
            addr,
            slots: ask.slots,
            role,
        };
        self.children.insert(id, child);
    }

    pub fn child_left(&mut self, id: ChildId) {
        self.children.remove(&id);
    }

    /// The child whose slot a node that serves others should have: one that serves nobody, or else one the newcomer
    /// was sent to in vain. The replaced child becomes the newcomer's, so even a false accusation keeps it served.
    fn victim(&mut self, peer: PeerId, ask: &Ask) -> Option<ChildId> {
        if ask.slots == 0 {
            return None;
        }
        let served = self.with_role(Role::Served);
        let idle = served.iter().find(|id| self.children[id].slots == 0);
        if let Some(idle) = idle {
            return Some(*idle);
        }
        let accused = served
            .into_iter()
            .find(|id| ask.accused.contains(&self.children[id].peer))?;
        self.accusers.insert(peer).then_some(accused)
    }

    fn refusal(&mut self, to: PeerId) -> Notice {
        Notice {
            kind: NoticeKind::Refused,
            path: self.path(),
            candidates: self.referrals(to),
            complete_us: 0,
        }
    }

    /// Children that say they can serve others, at the addresses they connected from.
    fn referrals(&mut self, to: PeerId) -> Vec<Candidate> {
        let children = self.children.values();
        let mut candidates: Vec<Candidate> = children
            .filter(|child| child.role == Role::Served && child.slots > 0 && child.peer != to)
            .map(|child| Candidate {
                peer: child.peer,
                addrs: vec![child.addr],
            })
            .collect();
        self.random.shuffle(&mut candidates);
        candidates.truncate(MAX_NAMED);
        candidates
    }

    /// Whether this node has the stream to give, or will in a moment.
    fn is_live(&self, now: Millis) -> bool {
        let Some(up) = &self.up else { return true };
        let promised = |parent: &Parent| now <= parent.since + STARVED;
        !self.needs_parent(now)
            && (self.has_frames(now) || up.parent.as_ref().is_some_and(promised))
    }

    /// Whether the stream is flowing. Without it, a child told to move would lose its last groups here.
    fn has_frames(&self, now: Millis) -> bool {
        let up = self.up.as_ref();
        up.is_none_or(|up| up.last_new > 0 && now <= up.last_new + FRESH)
    }
}

/// The side towards the publisher.
impl Swarm {
    /// A frame passed every check. If nobody else brought it before, `new_us` is the publisher's time up to which this
    /// node now has the stream without a hole. Do not report a frame as new if it is too old to pass on.
    pub fn frame(&mut self, session: ParentId, new_us: Option<u64>, now: Millis) {
        let Some(up) = &mut self.up else { return };
        if let Some(new_us) = new_us {
            up.last_new = now;
            up.complete_us = up.complete_us.max(new_us);
        }
        if let Some(parent) = up.parent_at(session) {
            parent.link.heard = now;
            if new_us.is_some() {
                parent.brought = Some(now);
            }
        }
    }

    /// Fails if an honest node could not have sent the notice.
    pub fn notice(
        &mut self,
        session: ParentId,
        notice: Notice,
        now: Millis,
    ) -> Result<(), Violation> {
        let Some(up) = &mut self.up else {
            return Ok(());
        };
        let Notice {
            kind,
            path,
            candidates,
            complete_us,
        } = notice;
        if let Some(parent) = up.parent_at(session) {
            parent.link.heard = now;
            parent.link.path = path;
            match kind {
                NoticeKind::Alive if parent.link.path.contains(&self.me) => {
                    let peer = parent.link.peer;
                    up.parent.take_if(|parent| parent.link.peer == peer);
                    up.former.take_if(|(former, _)| former.link.peer == peer);
                    self.actions.push(Action::Leave(session));
                    self.avoid(peer, now);
                }
                NoticeKind::Alive => {}
                NoticeKind::Move => {
                    parent.leaving = true;
                    let to = candidates.into_iter().next();
                    up.handover = to.map(|to| (to, now + HANDOVER));
                }
                _ => return Err(Violation::Malformed),
            }
        } else if let Some(standby) = up.standbys.iter_mut().find(|s| s.session == session) {
            standby.heard = now;
            standby.path = path;
            standby.complete_us = complete_us;
            match kind {
                NoticeKind::Alive if complete_us >= up.complete_us.saturating_add(AHEAD_US) => {
                    standby.ahead_since.get_or_insert(now);
                }
                NoticeKind::Alive => standby.ahead_since = None,
                NoticeKind::Refused => {
                    let path = mem::take(&mut standby.path);
                    up.standbys.retain(|standby| standby.session != session);
                    self.actions.push(Action::Leave(session));
                    self.learn(&path, candidates);
                }
                _ => return Err(Violation::Malformed),
            }
        } else if let Some(asking) = up.asking.take_if(|a| a.link.session == session) {
            self.answer(asking, kind, path, candidates, now)?;
        }
        Ok(())
    }

    /// A connection this node opened is gone.
    pub fn parent_left(&mut self, session: ParentId, now: Millis) {
        let Some(up) = &mut self.up else { return };
        up.former
            .take_if(|(former, _)| former.link.session == session);
        let parent = up.parent.take_if(|parent| parent.link.session == session);
        let standby = up.standbys.iter().position(|s| s.session == session);
        let standby = standby.map(|index| up.standbys.remove(index));
        let asking = up.asking.take_if(|asking| asking.link.session == session);
        // Being told to move is no failure.
        let parent = parent.filter(|parent| !parent.leaving);
        let lost = parent
            .map(|parent| parent.link)
            .or(standby)
            .or(asking.map(|asking| asking.link));
        if let Some(lost) = lost {
            self.failed(lost.peer, now);
        }
    }

    fn answer(
        &mut self,
        asking: Asking,
        kind: NoticeKind,
        path: Vec<PeerId>,
        candidates: Vec<Candidate>,
        now: Millis,
    ) -> Result<(), Violation> {
        let Some(up) = &mut self.up else {
            return Ok(());
        };
        let (session, peer) = (asking.link.session, asking.link.peer);
        let later = kind == NoticeKind::AcceptedLater;
        match kind {
            // Sent before the request arrived.
            NoticeKind::Alive => up.asking = Some(asking),
            NoticeKind::Accepted | NoticeKind::AcceptedLater if asking.subscribe => {
                let link = Peer {
                    path,
                    heard: now,
                    ..asking.link
                };
                let displaced = candidates.first().filter(|_| later);
                let displaced = displaced.filter(|child| !self.barred.contains(&child.peer));
                self.expected = displaced.map(|child| (child.peer, now + EXPECTED));
                self.adopt(link, later, asking.is_upgrade, now);
            }
            NoticeKind::Ready if !asking.subscribe => {
                let link = Peer {
                    path,
                    heard: now,
                    ..asking.link
                };
                if self.suits_as_standby(&link) && !self.depends_on_standby(&link) {
                    if let Some(up) = &mut self.up {
                        up.standbys.push(link);
                        up.search_pause = REFUSED;
                    }
                } else {
                    self.actions.push(Action::Leave(session));
                    self.avoid(peer, now);
                    self.learn(&link.path, candidates);
                }
            }
            NoticeKind::Refused => {
                self.actions.push(Action::Leave(session));
                self.avoid(peer, now);
                if let Some(up) = &mut self.up {
                    let record = up.records.entry(peer).or_default();
                    record.refused_at = Some(now);
                    record.named = candidates.iter().map(|other| other.peer).collect();
                }
                self.learn(&path, candidates);
            }
            NoticeKind::UnknownTrack => {
                up.root_unknown |= up.root.peer == peer;
                self.actions.push(Action::Leave(session));
                self.failed(peer, now);
            }
            _ => return Err(Violation::Malformed),
        }
        Ok(())
    }

    fn adopt(&mut self, link: Peer, later: bool, is_upgrade: bool, now: Millis) {
        let needs_parent = self.needs_parent(now);
        let recovered = !needs_parent && !is_upgrade;
        let useless = link.path.contains(&self.me) || link.path.len() >= MAX_PATH;
        let Some(up) = &mut self.up else { return };
        if recovered || useless {
            self.actions.push(Action::Leave(link.session));
            if useless {
                self.failed(link.peer, now);
            }
            return;
        }
        // A node without any frame starts with the next group, not in the middle of one.
        let later = later || up.last_new == 0;
        let since = if later { now + LATER } else { now };
        let parent = Parent {
            link,
            since,
            leaving: false,
            brought: None,
        };
        up.handover = None;
        let Some(old) = up.parent.replace(parent) else {
            return;
        };
        if needs_parent && !old.leaving {
            return self.give_up(old, now);
        }
        let stays = if old.leaving { FAREWELL } else { TRIAL_MAX };
        let former = up.former.replace((old, now + stays));
        let former = former.map(|(former, _)| Action::Leave(former.link.session));
        self.actions.extend(former);
    }

    /// Leaves a parent that failed.
    fn give_up(&mut self, parent: Parent, now: Millis) {
        let Peer { peer, session, .. } = parent.link;
        if let (None, Some(up)) = (parent.brought, &mut self.up) {
            up.records.entry(peer).or_default().failures += BROKEN_PROMISE;
        }
        self.actions.push(Action::Leave(session));
        self.failed(peer, now);
    }

    fn needs_parent(&self, now: Millis) -> bool {
        let Some(up) = &self.up else { return false };
        up.parent
            .as_ref()
            .is_none_or(|parent| parent.is_useless(now))
    }

    /// A standby below this node, or below the parent it would replace, fails together with it. Below the publisher
    /// everyone is, and without it there is no stream.
    fn suits_as_standby(&self, standby: &Peer) -> bool {
        let Some(up) = &self.up else { return false };
        let shared = |parent: &Parent| {
            let parent = parent.link.peer;
            standby.peer == parent || parent != up.root.peer && standby.path.contains(&parent)
        };
        !standby.path.contains(&self.me)
            && standby.path.len() < MAX_PATH
            && !up.parent.as_ref().is_some_and(shared)
    }

    /// Whether the peer and a standby fail together.
    fn depends_on_standby(&self, peer: &Peer) -> bool {
        self.up.as_ref().is_some_and(|up| {
            let above = |one: &Peer, other: &Peer| {
                one.peer != up.root.peer && other.path.contains(&one.peer)
            };
            let mut standbys = up.standbys.iter();
            standbys.any(|standby| above(standby, peer) || above(peer, standby))
        })
    }

    fn tend_parent(&mut self, now: Millis) {
        let needs_parent = self.needs_parent(now);
        let liar = self.up.as_mut().filter(|_| needs_parent).and_then(|up| {
            let (former, _) = up.former.take_if(|(former, _)| !former.is_useless(now))?;
            up.parent.replace(former)
        });
        if let Some(liar) = liar {
            self.give_up(liar, now);
        }
        let needs_parent = self.needs_parent(now);
        let standbys = self.up.iter().flat_map(|up| &up.standbys);
        let unfit = standbys.filter(|standby| !self.suits_as_standby(standby));
        let unfit: Vec<ParentId> = unfit.map(|standby| standby.session).collect();
        let Some(up) = &mut self.up else { return };

        up.started.get_or_insert(now);
        if let Some(parent) = &up.parent
            && !needs_parent
            && now > parent.since + PROVEN
        {
            up.records.remove(&parent.link.peer);
        }
        let is_proven = up
            .parent
            .as_ref()
            .is_some_and(|parent| parent.brought.is_some() && now > parent.since + TRIAL);
        let is_done =
            |(former, until): &mut (Parent, Millis)| now > *until || is_proven && !former.leaving;
        if let Some((former, _)) = up.former.take_if(is_done) {
            self.actions.push(Action::Leave(former.link.session));
        }
        let is_silent = |standby: &Peer| now > standby.heard + STANDBY_SILENT;
        let is_lost = |standby: &mut Peer| is_silent(standby) || unfit.contains(&standby.session);
        let lost: Vec<Peer> = up.standbys.extract_if(.., is_lost).collect();
        let overdue =
            |asking: &mut Asking| now > asking.deadline || needs_parent && !asking.subscribe;
        let overdue = up.asking.take_if(overdue);
        for standby in lost {
            self.actions.push(Action::Leave(standby.session));
            if is_silent(&standby) {
                self.failed(standby.peer, now);
            }
        }
        if let Some(asking) = overdue {
            self.actions.push(Action::Leave(asking.link.session));
            if now > asking.deadline {
                self.failed(asking.link.peer, now);
            }
        }
        self.ask_someone(needs_parent, now);
    }

    fn ask_someone(&mut self, needs_parent: bool, now: Millis) {
        let Some(up) = &mut self.up else { return };
        if up.asking.is_some() {
            return;
        }
        up.handover.take_if(|(_, until)| now > *until);
        // A parent that never brought anything is not late but useless, which is found out soon enough.
        let has_delivered = up.parent.as_ref().is_some_and(|p| p.brought.is_some());
        let is_ahead = |standby: &Peer| {
            let since = standby.ahead_since.filter(|_| has_delivered);
            since.is_some_and(|since| now >= since + AHEAD_FOR)
        };
        let is_wanted = |standby: &&Peer| {
            let is_wanted = if needs_parent {
                // One that has nothing new starves together with this node.
                up.handover.is_none() && standby.complete_us > up.complete_us
            } else {
                is_ahead(standby)
            };
            is_wanted && now <= standby.heard + SILENT
        };
        let wanted = up.standbys.iter().filter(is_wanted);
        let freshest = wanted.max_by_key(|standby| standby.complete_us);
        let freshest = freshest.map(|standby| standby.session);
        let standby = up.standbys.iter().position(|s| Some(s.session) == freshest);
        let standby = standby.map(|index| up.standbys.remove(index));
        if let Some(standby) = standby {
            let (session, ask) = (standby.session, self.ask(true, &standby.peer, now));
            self.actions.push(Action::Subscribe { session, ask });
            return self.expect(standby, true, !needs_parent, now + ANSWER);
        }
        if !needs_parent && up.standbys.len() >= STANDBYS {
            return;
        }
        let Some(to) = self.next_candidate(needs_parent, now) else {
            return;
        };
        let ask = self.ask(needs_parent, &to.peer, now);
        let Some(up) = &mut self.up else { return };
        let session = ParentId(up.next_session);
        up.next_session += 1;
        let link = Peer {
            session,
            peer: to.peer,
            path: Vec::new(),
            heard: now,
            ahead_since: None,
            complete_us: 0,
        };
        self.actions.push(Action::Connect { session, to, ask });
        self.expect(link, needs_parent, false, now + CONNECT);
    }

    fn expect(&mut self, link: Peer, subscribe: bool, is_upgrade: bool, deadline: Millis) {
        if let Some(up) = &mut self.up {
            up.asking = Some(Asking {
                link,
                subscribe,
                is_upgrade,
                deadline,
            });
        }
    }

    fn ask(&self, subscribe: bool, to: &PeerId, now: Millis) -> Ask {
        let named = self.record(to).map_or(&[][..], |record| &record.named);
        let last_new = |up: &Up| up.last_new.max(up.started.unwrap_or(now));
        let last_new = self.up.as_ref().map_or(now, last_new);
        // Without a free slot this node could not carry the child it replaces, let alone what hangs below that.
        let is_desperate = now > last_new + DESPERATE && self.free_slots() > 0;
        let in_vain = named.iter();
        let in_vain = in_vain.filter(|peer| is_desperate && self.was_in_vain(peer, now, 0));
        // A hostile peer keeps its slot until its parent hears of it, since it only attacks its children.
        let accused = self.barred.newest_first().chain(in_vain);
        Ask {
            subscribe,
            slots: self.slots,
            accused: accused.copied().take(MAX_NAMED).collect(),
        }
    }

    fn record(&self, peer: &PeerId) -> Option<&Record> {
        self.up.as_ref()?.records.get(peer)
    }

    /// Whether the peer lately failed, or refused and everyone it named was no better. Being full is no fault.
    fn was_in_vain(&self, peer: &PeerId, now: Millis, depth: usize) -> bool {
        /// Two liars may name each other.
        const MAX_DEPTH: usize = 4;

        let lately = |at: Option<Millis>| at.is_some_and(|at| now < at + ACCUSABLE);
        let nobody_better = |record: &Record| {
            let mut named = record.named.iter();
            depth < MAX_DEPTH && named.all(|other| self.was_in_vain(other, now, depth + 1))
        };
        self.barred.contains(peer)
            || self.record(peer).is_some_and(|record| {
                lately(record.failed_at) || lately(record.refused_at) && nobody_better(record)
            })
    }

    fn next_candidate(&mut self, needs_parent: bool, now: Millis) -> Option<Candidate> {
        let up = self.up.as_mut()?;
        let children = &self.children;
        let usable = |up: &Up, peer: &PeerId| {
            let record = up.records.get(peer);
            *peer != self.me
                && !self.barred.contains(peer)
                && record.is_none_or(|record| record.avoid_until <= now)
        };
        let known = |up: &Up, peer: &PeerId| {
            let parent = up.parent.as_ref().map(|parent| &parent.link.peer);
            parent == Some(peer)
                || up.standbys.iter().any(|standby| standby.peer == *peer)
                || children
                    .values()
                    .any(|child| child.role == Role::Served && child.peer == *peer)
        };
        if let Some((to, _)) = up.handover.as_ref().filter(|_| needs_parent) {
            return Some(to.clone()).filter(|to| usable(up, &to.peer));
        }
        while let Some(to) = up.untried.pop() {
            if usable(up, &to.peer) && !known(up, &to.peer) {
                return Some(to);
            }
        }
        if !usable(up, &up.root.peer) || !needs_parent && now < up.search_at {
            return None;
        }
        if !needs_parent {
            up.search_at = now + up.search_pause;
            up.search_pause = (2 * up.search_pause).min(SEARCH_MAX);
        }
        Some(up.root.clone())
    }

    /// Remembers where a node sent this one, unless that part of the tree hangs from this node or its parent.
    fn learn(&mut self, path: &[PeerId], mut candidates: Vec<Candidate>) {
        /// Far more than a search leaves behind among honest nodes.
        const MAX_UNTRIED: usize = 64;

        let Some(up) = &mut self.up else { return };
        let parent = up.parent.as_ref().map(|parent| parent.link.peer);
        let shared = parent.filter(|parent| *parent != up.root.peer);
        if path.contains(&self.me) || shared.is_some_and(|parent| path.contains(&parent)) {
            return;
        }
        self.random.shuffle(&mut candidates);
        for candidate in candidates {
            up.untried.retain(|known| known.peer != candidate.peer);
            up.untried.push(candidate);
        }
        let excess = up.untried.len().saturating_sub(MAX_UNTRIED);
        up.untried.drain(..excess);
    }

    /// Leaves a node alone for a moment that is of no use now but broke no promise.
    fn avoid(&mut self, peer: PeerId, now: Millis) {
        let mut until = now + REFUSED + self.random.below(REFUSED / 2);
        if let Some(up) = &mut self.up {
            if up.handover.as_ref().is_some_and(|(to, _)| to.peer == peer) {
                until = now + HANDOVER_RETRY;
            }
            up.records.entry(peer).or_default().avoid_until = until;
            up.trim_records();
        }
    }

    /// Leaves a node alone for longer each time it fails.
    fn failed(&mut self, peer: PeerId, now: Millis) {
        let Some(up) = &mut self.up else { return };
        up.handover.take_if(|(to, _)| to.peer == peer);
        let max = if peer == up.root.peer {
            FAILED_ROOT_MAX
        } else {
            FAILED_MAX
        };
        let record = up.records.entry(peer).or_default();
        let pause = (FAILED << record.failures.min(8)).min(max);
        record.failures += 1;
        record.failed_at = Some(now);
        record.avoid_until = now + pause + self.random.below(pause / 4);
        up.trim_records();
    }
}

impl Up {
    /// The parent, or the one before it while it stays.
    fn parent_at(&mut self, session: ParentId) -> Option<&mut Parent> {
        let former = self.former.as_mut().map(|(former, _)| former);
        let mut parents = self.parent.iter_mut().chain(former);
        parents.find(|parent| parent.link.session == session)
    }

    fn trim_records(&mut self) {
        const MAX_RECORDS: usize = 512;

        while self.records.len() > MAX_RECORDS {
            let oldest = self
                .records
                .iter()
                .min_by_key(|(_, record)| record.avoid_until);
            let Some(peer) = oldest.map(|(peer, _)| *peer) else {
                return;
            };
            self.records.remove(&peer);
        }
    }
}

impl Parent {
    fn is_useless(&self, now: Millis) -> bool {
        self.leaving
            || now > self.link.heard + SILENT
            || now > self.since.max(self.brought.unwrap_or(0)) + STARVED
            || self.link.path.len() >= MAX_PATH
    }
}
