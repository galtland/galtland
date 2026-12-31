// SPDX-License-Identifier: AGPL-3.0-only

//! Where a node sits in the tree: which node it takes the stream from, and which it serves.
//!
//! [`Swarm`] is told what happened and when, and answers with [`Action`]s. It trusts no claim with more than its own
//! efficiency: whatever peers say about their path, capacity or candidates, only new verified frames keep a parent.

use std::collections::BTreeMap;
use std::mem;
use std::net::SocketAddr;

use crate::id::{PeerId, RelayId};
use crate::link::Candidate;
use crate::peers::PeerSet;
use crate::random::Random;
use crate::receive::Violation;
use crate::wire::{Ask, MAX_NAMED, MAX_PATH, Notice, NoticeKind, Reach, Want};

#[cfg(test)]
mod tests;

/// Milliseconds on a clock that never goes back.
pub type Millis = u64;

/// How often a node has to tell its children and standbys that it is there.
pub const HEARTBEAT: Millis = 200;

/// A parent that sent nothing at all for this long has vanished.
pub const SILENT: Millis = 600;
/// How long the connection to a silent parent is kept when that same peer is asked again. While there is one, a new one
/// goes the same way, though the peer may be reached another way by now. After a short pause the old one goes on sooner.
const HUNG: Millis = 900;
/// A parent that brought no new frame for this long is of no use, whatever else it sends. Longer than it takes the
/// child of a vanished node to recover, so that its own children stay with it.
const STARVED: Millis = 1_200;
/// The same for a parent that has nothing new either, by its own account. It is looking for a parent itself, and is
/// quicker at that if the nodes below it stay where they are.
const PATIENT: Millis = 2_400;
/// The same for a parent next to the publisher, which has no excuse.
const PROMPT: Millis = 700;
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
/// The same for a node without a parent, which cannot wait for the slowest.
const CONNECT_NOW: Millis = 900;
const ANSWER: Millis = 700;
/// Both take longer through a relay. Measured with 240 ms round trips and 1% loss: 0.6 s from a node that is connected
/// to the relay, 1.1 s from a new one, 0.5 s more for another relay, and a second more after a loss.
const INTRODUCE: Millis = 3_000;
const INTRODUCE_NOW: Millis = 1_500;
/// How long a relayed connection may take from the answer to a direct path. Measured: 0.2 to 0.7 s, 0.9 at worst.
const PUNCH: Millis = 2_000;
/// How long it may take relays to tell a node its own address, without which there is no such path.
const LOCATE: Millis = 3_000;
/// A standby that has the stream this much further than this node, without a hole, for so long makes the better parent.
/// So a parent that is late or keeps some frames back is left, but not when everyone is late: moving makes that worse.
const AHEAD_US: u64 = 1_000_000;
const AHEAD_FOR: Millis = 1_000;
/// How long a new parent of a node that shares nothing has before it can be left for that. A node that moves is late,
/// and first has to catch up. Every move costs a phone data. Nodes that others hang from cannot wait that long.
const CATCH_UP: Millis = 3_000;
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
/// How often a node asks the publisher while that still serves a node which failed it.
const INSIST_RETRY: Millis = 200;

/// How long a newcomer that is accused itself has to leave a slot to others.
const DOUBTED: Millis = 600;
/// How long after its last new frame a node still waits for such a slot rather than look elsewhere. Its word may not
/// count.
const HOPEFUL: Millis = 2_500;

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
/// How many a node asks for a standby before it rests. Each refusal names more to ask, so without this it would go on
/// for ever in a tree without a free slot. The longest rest is shorter for a node that has no standby at all.
const ROUND: u32 = 8;
const REST_MAX: Millis = 8_000;
const REST_MAX_ALONE: Millis = 2_000;
/// The same for a phone, which starts again from the publisher after a pause that is so much longer.
const ROUND_PATIENT: u32 = 4;
const LONGER: Millis = 4;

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
    /// Send the request again, only because it says where this node is.
    Tell { session: ParentId, ask: Ask },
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
    /// Send the notice and nothing more. Close the connection once the child had time to read it.
    Dismiss(ChildId, Notice),
    /// Close a connection another node opened.
    Drop(ChildId),
}

/// The tree seen from one node.
pub struct Swarm {
    me: PeerId,
    slots: u8,
    reach: Reach,
    /// Where others can ask for this node.
    relay: Option<RelayId>,
    /// Whether relays have told by now how others can reach this node.
    is_located: bool,
    barred: PeerSet,
    random: Random,
    children: BTreeMap<ChildId, Child>,
    /// The last open nodes that asked for something, for confined ones, which need them. Every node asks the publisher
    /// first.
    open: Vec<Candidate>,
    accusations: Vec<Accusation>,
    /// Peers whose accusation had another one replaced, and those that were replaced. No accusation of theirs counts.
    spent: PeerSet,
    has_turned_away: bool,
    /// The child this node displaced. A slot is held for it until then.
    expected: Option<(PeerId, Millis)>,
    /// `None` for the publisher.
    up: Option<Up>,
    actions: Vec<Action>,
}

struct Accusation {
    by: PeerId,
    against: PeerId,
    since: Millis,
}

/// A child about to lose its slot.
struct Victim {
    child: ChildId,
    /// Whether the newcomer cannot wait until the child has found another parent.
    is_urgent: bool,
    /// Who accused it besides the newcomer, if that is the reason.
    accused_by: Option<PeerId>,
}

struct Child {
    candidate: Candidate,
    slots: u8,
    reach: Reach,
    role: Role,
    /// Whether nothing at all came from it lately.
    is_silent: bool,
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
    /// Whether the publisher has yet to hear of a peer that this node accuses.
    has_news: bool,
    /// Whether the parent failed next to the publisher, so that its slot is this node's to ask for.
    claims: bool,
    /// Whether the publisher still serves a node that this one accuses, and it is worth waiting for the slot.
    insists: bool,
    /// Search stack: the nodes referred last are tried first.
    untried: Vec<Candidate>,
    /// Whose connections closed within the last second, and when. The parent comes first.
    lost: Vec<(Candidate, Millis)>,
    /// When this node last seemed to get another network.
    relocated: Option<Millis>,
    records: BTreeMap<PeerId, Record>,
    started: Option<Millis>,
    last_new: Millis,
    /// Publisher's time up to which this node has the stream without a hole.
    complete_us: u64,
    searched: u32,
    search_at: Millis,
    search_pause: Millis,
    /// Until when a node rests that asked enough for now, and for how long the next time.
    rests_until: Millis,
    rest: Millis,
    root_unknown: bool,
}

struct Peer {
    session: ParentId,
    peer: PeerId,
    relay: Option<RelayId>,
    addrs: Vec<SocketAddr>,
    path: Vec<PeerId>,
    /// When the path last changed.
    moved: Millis,
    heard: Millis,
    /// Since when this node, as a standby, is far enough ahead.
    ahead_since: Option<Millis>,
    /// The same for that node, as it says.
    complete_us: u64,
}

struct Parent {
    link: Peer,
    /// Where this node is, as the parent knows it.
    told: (Option<RelayId>, Reach),
    /// New frames are due from this moment on.
    since: Millis,
    leaving: bool,
    /// When it last brought a new frame, or any frame while there is a former parent.
    brought: Option<Millis>,
    /// Since when it says that it has more than this node.
    withholds_since: Option<Millis>,
}

struct Asking {
    link: Peer,
    told: (Option<RelayId>, Reach),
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
    /// When it failed this node as a child of the publisher, which has the stream for sure.
    wronged_at: Option<Millis>,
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
            reach: Reach::default(),
            relay: None,
            is_located: false,
            barred: PeerSet::default(),
            random: Random(seed),
            children: BTreeMap::new(),
            open: Vec::new(),
            accusations: Vec::new(),
            spent: PeerSet::default(),
            has_turned_away: false,
            expected: None,
            up: root.map(|root| Up {
                root,
                next_session: 0,
                parent: None,
                former: None,
                standbys: Vec::new(),
                asking: None,
                handover: None,
                has_news: false,
                claims: false,
                insists: false,
                untried: Vec::new(),
                lost: Vec::new(),
                relocated: None,
                records: BTreeMap::new(),
                started: None,
                last_new: 0,
                complete_us: 0,
                searched: 0,
                search_at: 0,
                search_pause: REFUSED,
                rests_until: 0,
                rest: REFUSED,
                root_unknown: false,
            }),
            actions: Vec::new(),
        }
    }

    /// How others can reach this node, as far as it knows by now.
    pub fn locate(&mut self, relay: Option<RelayId>, reach: Option<Reach>) {
        let was_confined = self.reach == Reach::Confined;
        self.is_located = reach.is_some();
        self.relay = relay;
        self.reach = reach.unwrap_or_default();
        if self.reach == Reach::Confined {
            if !was_confined
                && let Some(up) = &mut self.up
                && let Some(asking) = up.asking.take()
            {
                // The other side would have refused, had it known.
                self.actions.push(Action::Leave(asking.link.session));
            }
            // Only open nodes could be its children. They have better choices, and if one of them hung from here, then
            // both would lose the stream at the same time, with nowhere to go.
            self.slots = 0;
        }
    }

    /// Ends every connection with the peer, whoever opened it, and has nothing to do with it again.
    pub fn bar(&mut self, peer: PeerId) {
        self.barred.insert(peer);
        let children = self.children.iter();
        let children = children.filter(|(_, child)| child.candidate.peer == peer);
        for child in children.map(|(id, _)| *id).collect::<Vec<_>>() {
            self.children.remove(&child);
            self.actions.push(Action::Drop(child));
        }
        let Some(up) = &mut self.up else { return };
        let parent = up.parent.take_if(|parent| parent.link.peer == peer);
        up.has_news = true;
        up.claims |= parent
            .as_ref()
            .is_some_and(|parent| up.is_top(&parent.link));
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
        self.tell_parent(now);
        // Standbys count on a slot and a live stream here.
        let needs_parent = self.needs_parent(now);
        for id in self.with_role(Role::Standby) {
            let child = &self.children[&id];
            if needs_parent || self.free_slots() == 0 && self.yielding(child.reach).is_none() {
                let notice = self.refusal(child.candidate.peer, child.reach);
                self.children.remove(&id);
                self.actions.push(Action::Notify(id, notice));
            }
        }
        mem::take(&mut self.actions)
    }

    /// Whether somebody who wanted the stream was ever refused because every slot was taken.
    pub fn has_turned_away(&self) -> bool {
        self.has_turned_away
    }

    /// How many children this node serves.
    pub fn served(&self) -> usize {
        self.with_role(Role::Served).len()
    }

    /// Serves no more than this from now on. Whoever has to leave goes to one that stands by for it. A child that stays
    /// is a worse choice, since its slots may be taken.
    pub fn set_slots(&mut self, slots: u8) {
        // Such a node serves nobody, whatever its line carries.
        if self.reach == Reach::Confined {
            return;
        }
        self.slots = slots;
        while self.served() > usize::from(slots) {
            // One that nobody hangs from, or else the last that came.
            let children = self.children.iter();
            let served = children.filter(|(_, child)| child.role == Role::Served);
            let leaves = served.max_by_key(|(id, child)| (child.slots == 0, **id));
            let Some(leaves) = leaves.map(|(id, _)| *id) else {
                return;
            };
            self.children.remove(&leaves);
            let notice = Notice {
                kind: NoticeKind::Move,
                path: self.path(),
                candidates: Vec::new(),
                complete_us: 0,
                clock_us: 0,
            };
            self.actions.push(Action::Dismiss(leaves, notice));
        }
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
    /// `addr` is where the peer connected from, unless that was through a relay.
    pub fn request(
        &mut self,
        id: ChildId,
        peer: PeerId,
        addr: Option<SocketAddr>,
        ask: &Ask,
        now: Millis,
    ) {
        self.children.remove(&id);
        if self.is_barred(&peer) {
            // It was connected before, and had not asked for anything yet.
            return self.actions.push(Action::Drop(id));
        }
        if self.needs_parent(now) || self.path().contains(&peer) {
            let notice = Notice {
                candidates: Vec::new(),
                ..self.refusal(peer, ask.reach)
            };
            return self.actions.push(Action::Notify(id, notice));
        }
        self.hear(peer, ask, now);
        if ask.want != Want::Standby {
            // What this node can see for itself takes no second accuser, and no wait until the transport gives up.
            let is_gone = |child: &Child| {
                child.is_silent
                    && child.role != Role::Standby
                    && ask.accused.contains(&child.candidate.peer)
            };
            let gone = self.children.extract_if(.., |_, child| is_gone(child));
            self.actions.extend(gone.map(|(id, _)| Action::Drop(id)));
        }
        let newcomer = Candidate {
            peer,
            relay: ask.relay,
            addrs: addr.into_iter().collect(),
        };
        self.note_open(&newcomer, ask);

        if ask.want == Want::Stream {
            self.replace(peer, Role::Served);
        }
        self.expected
            .take_if(|(expected, until)| *expected == peer || now > *until);
        let free = self
            .free_slots()
            .saturating_sub(self.expected.is_some().into());
        let victim = match ask.want {
            Want::Standby => None,
            _ if free > 0 || !self.has_frames(now) => None,
            _ => self.victim(peer, ask, now),
        };
        let waits = |child: &&Child| child.role == Role::Standby && child.candidate.peer != peer;
        let standbys = self.children.values().filter(waits).count();
        let has_room = match ask.want {
            _ if !self.reach.joins(ask.reach) => false,
            Want::Standby => {
                standbys < MAX_STANDBYS && (free > 0 || self.yielding(ask.reach).is_some())
            }
            Want::Stream | Want::Slot => free > 0 || victim.is_some(),
        };
        if !has_room {
            self.has_turned_away |= ask.want != Want::Standby && self.reach.joins(ask.reach);
            let notice = self.refusal(peer, ask.reach);
            return self.actions.push(Action::Notify(id, notice));
        }
        let notice = |kind, path, candidates| Notice {
            kind,
            path,
            candidates,
            complete_us: 0,
            clock_us: 0,
        };
        let child = |candidate, role| Child {
            candidate,
            slots: ask.slots,
            reach: ask.reach,
            role,
            is_silent: false,
        };
        match ask.want {
            Want::Slot => {
                let free = notice(NoticeKind::Free, self.path(), Vec::new());
                return self.actions.push(Action::Notify(id, free));
            }
            Want::Standby => {
                self.replace(peer, Role::Standby);
                let referrals = self.referrals(peer, ask.reach);
                let ready = notice(NoticeKind::Ready, self.path(), referrals);
                self.actions.push(Action::Notify(id, ready));
                self.children.insert(id, child(newcomer, Role::Standby));
                return;
            }
            Want::Stream => {}
        }
        let Some(victim) = victim else {
            let referrals = self.referrals(peer, ask.reach);
            self.actions.push(Action::Serve {
                child: id,
                notice: notice(NoticeKind::Accepted, self.path(), referrals),
                replacing: None,
            });
            self.children.insert(id, child(newcomer, Role::Served));
            return;
        };

        if let Some(second) = victim.accused_by {
            self.spend(peer, second, self.children[&victim.child].candidate.peer);
        }
        // If the newcomer has waited long enough, the child is cut off. Otherwise it may take its time.
        let Victim { is_urgent, .. } = victim;
        let displaced = &self.children[&victim.child];
        // If they cannot have a direct path, the replaced child has to look elsewhere.
        let can_follow = displaced.reach.joins(ask.reach);
        let displaced = can_follow.then(|| displaced.candidate.clone());
        let new_parent = can_follow.then(|| newcomer.clone());
        self.actions.push(Action::Serve {
            child: id,
            notice: notice(
                NoticeKind::AcceptedLater,
                self.path(),
                displaced.into_iter().collect(),
            ),
            replacing: Some(victim.child).filter(|_| !is_urgent),
        });
        let notice = notice(
            NoticeKind::Move,
            self.path(),
            new_parent.into_iter().collect(),
        );
        if is_urgent {
            self.children.remove(&victim.child);
            self.actions.push(Action::Dismiss(victim.child, notice));
        } else {
            if let Some(old) = self.children.get_mut(&victim.child) {
                old.role = Role::Leaving(id);
            }
            self.actions.push(Action::Notify(victim.child, notice));
        }
        self.children.insert(id, child(newcomer, Role::Served));
    }

    /// The peer is back on a new connection, so the old one is dead or pointless.
    fn replace(&mut self, peer: PeerId, role: Role) {
        let is_old = |child: &Child| {
            // It was to move below a child that is gone, and gets no more than the last groups.
            let is_orphan = matches!(child.role, Role::Leaving(successor) if !self.children.contains_key(&successor));
            child.candidate.peer == peer
                && (child.role == role || role == Role::Served && is_orphan)
        };
        let old = self.children.iter().filter(|(_, child)| is_old(child));
        for old in old.map(|(id, _)| *id).collect::<Vec<_>>() {
            self.children.remove(&old);
            self.actions.push(Action::Drop(old));
        }
    }

    /// A child that has the stream says where it is now, and connected from `addr`.
    pub fn child_moved(&mut self, id: ChildId, addr: Option<SocketAddr>, ask: &Ask) {
        let Some(child) = self.children.get_mut(&id) else {
            return;
        };
        (child.slots, child.reach) = (ask.slots, ask.reach);
        child.candidate.relay = ask.relay;
        child.candidate.addrs = addr.into_iter().collect();
        let candidate = child.candidate.clone();
        self.note_open(&candidate, ask);
    }

    /// Whether nothing at all came from the child for [`SILENT`], not even a sign that it got what was sent to it.
    pub fn child_silent(&mut self, id: ChildId, is_silent: bool) {
        if let Some(child) = self.children.get_mut(&id) {
            child.is_silent = is_silent;
        }
    }

    fn note_open(&mut self, candidate: &Candidate, ask: &Ask) {
        if ask.reach == Reach::Open && ask.slots > 0 {
            self.open.retain(|known| known.peer != candidate.peer);
            self.open.push(candidate.clone());
            let excess = self.open.len().saturating_sub(MAX_NAMED - STANDBYS);
            self.open.drain(..excess);
        }
    }

    pub fn child_left(&mut self, id: ChildId) {
        self.children.remove(&id);
    }

    /// Notes whom the peer accuses now.
    fn hear(&mut self, by: PeerId, ask: &Ask, now: Millis) {
        /// Far more than there are among honest nodes.
        const MAX_ACCUSATIONS: usize = 512;

        let accused = |peer: &PeerId| *peer != by && ask.accused.contains(peer);
        self.accusations.retain(|known| {
            now <= known.since + ACCUSABLE && (known.by != by || accused(&known.against))
        });
        if self.spent.contains(&by) {
            return;
        }
        for against in ask.accused.iter().filter(|peer| accused(peer)) {
            let mut known = self.accusations.iter();
            if !known.any(|known| (known.by, known.against) == (by, *against)) {
                self.accusations.push(Accusation {
                    by,
                    against: *against,
                    since: now,
                });
            }
        }
        let excess = self.accusations.len().saturating_sub(MAX_ACCUSATIONS);
        self.accusations.drain(..excess);
    }

    /// The child whose slot the newcomer should have. A node that serves others gets that of one that serves nobody, or
    /// else of one that it and somebody else accuse. The replaced child becomes the newcomer's, so even a false
    /// accusation keeps it served.
    fn victim(&self, peer: PeerId, ask: &Ask, now: Millis) -> Option<Victim> {
        if let Some(child) = self.yielding(ask.reach) {
            return Some(Victim {
                child,
                // It lost a parent. The child still has this one, and somebody else that stands by.
                is_urgent: !ask.accused.is_empty(),
                accused_by: None,
            });
        }
        if ask.slots == 0 {
            return None;
        }
        let served = self.with_role(Role::Served);
        // The publisher makes no exception for confined ones, as in [`Self::yielding`]. Neither does a node that they
        // could not even have a direct path to.
        let is_spared = |child: &Child| {
            child.reach == Reach::Confined && self.reach == Reach::Open && self.up.is_some()
        };
        let is_idle = |child: &Child| child.slots == 0 && !is_spared(child);
        let idle = served.iter().find(|id| is_idle(&self.children[id]));
        if let Some(idle) = idle {
            return Some(Victim {
                child: *idle,
                is_urgent: false,
                accused_by: None,
            });
        }

        let is_doubted = self.accusations.iter().any(|known| known.against == peer);
        served.into_iter().find_map(|id| {
            // One that is only getting the slot now still shares it.
            if !self.with_role(Role::Leaving(id)).is_empty() {
                return None;
            }
            let against = self.children[&id].candidate.peer;
            let mut accusations = self.accusations.iter();
            let own = accusations.find(|known| (known.by, known.against) == (peer, against))?;
            let mut accusations = self.accusations.iter();
            let second = accusations.find(|known| known.by != peer && known.against == against)?;
            let wait = if is_doubted { DOUBTED } else { 0 };
            (now >= own.since + wait).then_some(Victim {
                child: id,
                is_urgent: true,
                accused_by: Some(second.by),
            })
        })
    }

    /// The child that gives way to a confined node, which can be served by few others. Preferably one that serves
    /// nobody. The publisher makes no exceptions: anyone can say that they are confined, and its slots are precious.
    fn yielding(&self, reach: Reach) -> Option<ChildId> {
        if reach != Reach::Confined || self.reach != Reach::Open || self.up.is_none() {
            return None;
        }
        let served = self.with_role(Role::Served).into_iter();
        let served = served.filter(|id| {
            self.children[id].reach != Reach::Confined
                && self.with_role(Role::Leaving(*id)).is_empty()
        });
        served.min_by_key(|id| self.children[id].slots)
    }

    /// Uses up the word of all who had a part in a replacement.
    fn spend(&mut self, by: PeerId, second: PeerId, replaced: PeerId) {
        for spent in [by, second, replaced] {
            self.spent.insert(spent);
        }
        let spent = &self.spent;
        self.accusations
            .retain(|known| known.against != replaced && !spent.contains(&known.by));
    }

    fn refusal(&mut self, to: PeerId, reach: Reach) -> Notice {
        Notice {
            kind: NoticeKind::Refused,
            path: self.path(),
            candidates: self.referrals(to, reach),
            complete_us: 0,
            clock_us: 0,
        }
    }

    /// Children that say they can serve others, at the addresses they connected from. Those that cannot have a direct
    /// path to the peer are left out. A confined peer is told of open nodes instead, wherever they are.
    fn referrals(&mut self, to: PeerId, reach: Reach) -> Vec<Candidate> {
        let mut candidates: Vec<Candidate> = if reach == Reach::Confined {
            let open = self.open.iter();
            let open = open.filter(|open| open.peer != to && !self.barred.contains(&open.peer));
            open.cloned().collect()
        } else {
            let children = self.children.values();
            let children = children.filter(|child| {
                child.role == Role::Served
                    && child.slots > 0
                    && child.reach.joins(reach)
                    && child.candidate.peer != to
            });
            children.map(|child| child.candidate.clone()).collect()
        };
        self.random.shuffle(&mut candidates);
        candidates.truncate(MAX_NAMED - STANDBYS);
        let standbys = self.up.iter().flat_map(|up| &up.standbys);
        let standbys = standbys.filter(|standby| standby.peer != to && !standby.path.contains(&to));
        let standbys = standbys.map(|standby| Candidate {
            peer: standby.peer,
            relay: standby.relay,
            addrs: standby.addrs.clone(),
        });
        candidates.extend(standbys);
        candidates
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
        // A new parent begins where this node was when it asked, so it has to catch up with the former one first.
        let is_on_trial = up.former.is_some();
        if let Some(parent) = up.parent_at(session) {
            parent.link.heard = now;
            if new_us.is_some() || is_on_trial {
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
        const MAX_NAMED: usize = 64;

        let Some(up) = &mut self.up else {
            return Ok(());
        };
        let Notice {
            kind,
            path,
            candidates,
            complete_us,
            clock_us: _,
        } = notice;
        let mine_us = up.complete_us;
        let root = up.root.peer;
        if let Some(parent) = up.parent_at(session) {
            parent.link.heard = now;
            if parent.link.path != path {
                parent.link.moved = now;
            }
            parent.link.path = path;
            match kind {
                NoticeKind::Alive if parent.link.path.contains(&self.me) => {
                    let peer = parent.link.peer;
                    let parent = up.parent.take_if(|parent| parent.link.peer == peer);
                    let former = up.former.take_if(|(former, _)| former.link.peer == peer);
                    up.wrong(peer, now);
                    for parent in parent.into_iter().chain(former.map(|(former, _)| former)) {
                        self.actions.push(Action::Leave(parent.link.session));
                    }
                    self.avoid(peer, now);
                }
                NoticeKind::Alive => {
                    parent.link.complete_us = complete_us;
                    if complete_us <= mine_us {
                        parent.withholds_since = None;
                    } else {
                        parent.withholds_since.get_or_insert(now);
                    }
                }
                NoticeKind::Move => {
                    parent.leaving = true;
                    let to = candidates.into_iter().next();
                    if parent.link.peer == root
                        && let Some(to) = &to
                    {
                        let named = &mut up.records.entry(root).or_default().named;
                        // Each time it sends this node to one. The latest say most.
                        named.retain(|peer| *peer != to.peer);
                        if named.len() >= MAX_NAMED {
                            named.remove(0);
                        }
                        named.push(to.peer);
                    }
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
                    if up.standbys.is_empty() {
                        self.search_anew();
                    }
                    self.learn(&path, candidates, now);
                }
                _ => return Err(Violation::Malformed),
            }
        } else if let Some(asking) = up.asking.take_if(|a| a.link.session == session) {
            self.answer(asking, kind, path, candidates, now)?;
        }
        Ok(())
    }

    /// The other end of a relayed connection has a slot, or stands by. That counts once the path is direct.
    pub fn punching(&mut self, session: ParentId, now: Millis) {
        let asking = self.up.as_mut().and_then(|up| up.asking.as_mut());
        if let Some(asking) = asking.filter(|asking| asking.link.session == session) {
            let locating = if self.is_located { 0 } else { LOCATE };
            asking.deadline = now + PUNCH + locating;
        }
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
        let was_parent = parent.is_some();
        // Being told to move is no failure.
        let parent = parent.filter(|parent| !parent.leaving);
        let lost = parent
            .map(|parent| parent.link)
            .or(standby)
            .or(asking.map(|asking| asking.link));
        if let Some(lost) = lost {
            self.failed(lost.peer, now);
            // Otherwise it never answered.
            if !lost.path.is_empty() {
                self.search_anew();
                self.lost(lost, was_parent, now);
            }
        }
    }

    /// If the parent and the standbys are gone at the same time, it is this node that has another network now. Its
    /// parent still has a slot for it, and strangers may not.
    fn lost(&mut self, peer: Peer, was_parent: bool, now: Millis) {
        const TOGETHER: Millis = 1_000;

        let Some(up) = &mut self.up else { return };
        up.lost.retain(|(_, at)| now <= at + TOGETHER);
        let index = if was_parent { 0 } else { up.lost.len() };
        let peer = Candidate {
            peer: peer.peer,
            relay: peer.relay,
            addrs: peer.addrs,
        };
        up.lost.insert(index, (peer, now));
        if up.lost.len() < STANDBYS || up.parent.is_some() || !up.standbys.is_empty() {
            return;
        }
        for (peer, _) in up.lost.drain(..).rev() {
            up.records.remove(&peer.peer);
            up.untried.retain(|known| known.peer != peer.peer);
            up.untried.push(peer);
        }
        (up.has_news, up.claims, up.insists) = (false, false, false);
        up.relocated = Some(now);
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
                    moved: now,
                    heard: now,
                    ..asking.link
                };
                let displaced = candidates.first().filter(|_| later);
                let displaced = displaced.filter(|child| !self.barred.contains(&child.peer));
                self.expected = displaced.map(|child| (child.peer, now + EXPECTED));
                self.adopt(link, asking.told, later, asking.is_upgrade, now);
            }
            NoticeKind::Ready if !asking.subscribe => {
                let link = Peer {
                    path,
                    moved: now,
                    heard: now,
                    ..asking.link
                };
                if self.suits_as_standby(&link) && !self.depends_on_standby(&link) {
                    if let Some(up) = &mut self.up {
                        up.standbys.push(link);
                        up.search_pause = REFUSED;
                        up.rest = REFUSED;
                    }
                } else {
                    self.actions.push(Action::Leave(session));
                    self.avoid(peer, now);
                    self.learn(&link.path, candidates, now);
                }
            }
            NoticeKind::Refused => {
                self.actions.push(Action::Leave(session));
                self.avoid(peer, now);
                let needs_parent = self.needs_parent(now);
                let mut named = candidates.iter().map(|other| &other.peer);
                let is_wronged = needs_parent && named.any(|other| self.is_accused(other, now));
                if let Some(up) = &mut self.up {
                    let is_root = peer == up.root.peer;
                    let insists = is_root && is_wronged && now < up.last_new + HOPEFUL;
                    if is_root {
                        up.insists = insists;
                        up.has_news |= insists;
                    } else if needs_parent && path != [up.root.peer, peer] {
                        up.wrong(peer, now);
                    }
                    let record = up.records.entry(peer).or_default();
                    if insists {
                        record.avoid_until = now + INSIST_RETRY;
                    }
                    record.refused_at = Some(now);
                    record.named = candidates.iter().map(|other| other.peer).collect();
                }
                self.learn(&path, candidates, now);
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

    fn adopt(
        &mut self,
        link: Peer,
        told: (Option<RelayId>, Reach),
        later: bool,
        is_upgrade: bool,
        now: Millis,
    ) {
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
            told,
            since,
            leaving: false,
            brought: None,
            withholds_since: None,
        };
        up.handover = None;
        up.insists = false;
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

    /// Whoever just lost a peer may soon lose more, so there is no time to rest.
    fn search_anew(&mut self) {
        if let Some(up) = &mut self.up {
            (up.searched, up.rest) = (0, REFUSED);
        }
    }

    /// Leaves a parent that failed.
    fn give_up(&mut self, parent: Parent, now: Millis) {
        self.search_anew();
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
            .is_none_or(|parent| parent.is_useless(now, up.is_top(&parent.link)))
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
            let (former, _) = up
                .former
                .take_if(|(former, _)| !former.is_useless(now, false))?;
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
        if let Some(parent) = up.parent.as_ref().filter(|parent| !parent.leaving) {
            let is_top = up.is_top(&parent.link);
            let record = up.records.entry(parent.link.peer).or_default();
            if !needs_parent {
                record.wronged_at = None;
            } else if record.wronged_at.is_none() && is_top {
                record.wronged_at = Some(now);
                up.has_news = true;
                up.claims = true;
            }
        }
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
        if !lost.is_empty() {
            self.search_anew();
        }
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
        self.leave_hung(now);
    }

    fn leave_hung(&mut self, now: Millis) {
        let Some(up) = &mut self.up else { return };
        let Some(asked) = up.asking.as_ref().map(|asking| asking.link.peer) else {
            return;
        };
        let is_hung = |parent: &Parent| parent.link.peer == asked && now > parent.link.heard + HUNG;
        let parent = up.parent.take_if(|parent| is_hung(parent));
        let former = up.former.take_if(|(former, _)| is_hung(former));
        let hung = parent.into_iter().chain(former.map(|(former, _)| former));
        self.actions
            .extend(hung.map(|parent| Action::Leave(parent.link.session)));
    }

    /// The parent names this node to others, so it has to know where that is.
    fn tell_parent(&mut self, now: Millis) {
        let here = (self.relay, self.reach);
        let parent = self.up.as_mut().and_then(|up| up.parent.as_mut());
        let parent = parent.filter(|parent| parent.told != here && !parent.leaving);
        if let Some(parent) = parent {
            parent.told = here;
            let (session, peer) = (parent.link.session, parent.link.peer);
            let ask = self.ask(true, &peer, now);
            self.actions.push(Action::Tell { session, ask });
        }
    }

    fn ask_someone(&mut self, needs_parent: bool, now: Millis) {
        let Some(up) = &mut self.up else { return };
        if up.asking.is_some() {
            return;
        }
        up.handover.take_if(|(_, until)| now > *until);
        // A parent that never brought anything is not late but useless, which is found out soon enough. And next to a
        // node that has only just begun to get frames from it, everyone seems to be ahead.
        let settles = if self.slots == 0 { CATCH_UP } else { AHEAD_FOR };
        let has_delivered = up
            .parent
            .as_ref()
            .is_some_and(|parent| parent.brought.is_some() && now >= parent.since + settles);
        let is_ahead = |standby: &Peer| {
            let since = standby.ahead_since.filter(|_| has_delivered);
            since.is_some_and(|since| now >= since + AHEAD_FOR)
        };
        let is_wanted = |standby: &&Peer| {
            let is_wanted = if needs_parent {
                // One that has nothing new starves together with this node. It still is the better place to wait,
                // unless there is a slot next to the publisher to be had.
                let is_ahead = standby.complete_us > up.complete_us;
                up.handover.is_none() && !up.claims && (is_ahead || !up.insists)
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
        up.has_news &= to.peer != up.root.peer;
        up.claims &= to.peer != up.root.peer;
        let session = ParentId(up.next_session);
        up.next_session += 1;
        let link = Peer {
            session,
            peer: to.peer,
            relay: to.relay,
            addrs: to.addrs.clone(),
            path: Vec::new(),
            moved: now,
            heard: now,
            ahead_since: None,
            complete_us: 0,
        };
        // A node that has yet to begin has nothing to lose by waiting. One with a new network has to find its relay again
        // first, whomever it asks.
        let has_relay = up.relocated.is_none_or(|at| now > at + INTRODUCE);
        let is_urgent = needs_parent && up.last_new > 0 && has_relay;
        let patience = match (to.relay.is_some(), is_urgent) {
            (true, true) => INTRODUCE_NOW,
            (true, false) => INTRODUCE,
            (false, _) if needs_parent => CONNECT_NOW,
            (false, _) => CONNECT,
        };
        self.actions.push(Action::Connect { session, to, ask });
        self.expect(link, needs_parent, false, now + patience);
    }

    fn expect(&mut self, link: Peer, subscribe: bool, is_upgrade: bool, deadline: Millis) {
        if let Some(up) = &mut self.up {
            up.asking = Some(Asking {
                link,
                told: (self.relay, self.reach),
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
        let records = self.up.iter().flat_map(|up| &up.records);
        let wronged = records.filter(|(_, record)| record.is_wronged(now));
        let wronged = wronged.map(|(peer, _)| peer);
        let accused = wronged.chain(self.barred.newest_first()).chain(in_vain);
        Ask {
            want: if subscribe {
                Want::Stream
            } else {
                Want::Standby
            },
            slots: self.slots,
            reach: self.reach,
            relay: self.relay,
            accused: accused.copied().take(MAX_NAMED).collect(),
        }
    }

    /// Whether the peer broke the rules, or lately failed this node next to the publisher.
    fn is_accused(&self, peer: &PeerId, now: Millis) -> bool {
        let record = self.record(peer);
        self.barred.contains(peer) || record.is_some_and(|record| record.is_wronged(now))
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
                    .any(|child| child.role == Role::Served && child.candidate.peer == *peer)
        };
        if let Some((to, _)) = up.handover.as_ref().filter(|_| needs_parent) {
            return Some(to.clone()).filter(|to| usable(up, &to.peer));
        }
        if up.has_news && usable(up, &up.root.peer) {
            return Some(up.root.clone());
        }
        if up.insists && needs_parent {
            return None;
        }
        // Nobody hangs from a node that shares nothing, so it can wait. A confined one has few that can serve it, and
        // must know them before it needs them.
        let is_patient = !needs_parent && self.slots == 0 && self.reach != Reach::Confined;
        if is_patient && now < up.search_at {
            return None;
        }
        // Others go on where they stopped. The slots near the publisher are taken first, so whoever starts there again
        // finds none.
        let rests = !needs_parent && !is_patient;
        if rests && up.searched >= ROUND {
            if now < up.rests_until {
                return None;
            }
            up.searched = 0;
        }
        while !is_patient || up.searched < ROUND_PATIENT {
            let Some(to) = up.untried.pop() else { break };
            if usable(up, &to.peer) && !known(up, &to.peer) {
                up.searched += u32::from(!needs_parent);
                if rests && up.searched >= ROUND {
                    let is_alone = up.standbys.is_empty();
                    let max = if is_alone { REST_MAX_ALONE } else { REST_MAX };
                    up.rests_until = now + up.rest;
                    up.rest = (2 * up.rest).min(max);
                }
                return Some(to);
            }
        }
        if !usable(up, &up.root.peer) || !needs_parent && now < up.search_at {
            return None;
        }
        if !needs_parent {
            if is_patient {
                up.searched = 0;
            }
            up.search_at = now + up.search_pause * if is_patient { LONGER } else { 1 };
            up.search_pause = (2 * up.search_pause).min(SEARCH_MAX);
        }
        Some(up.root.clone())
    }

    /// Remembers where a node sent this one, unless that part of the tree hangs from this node or its parent.
    fn learn(&mut self, path: &[PeerId], mut candidates: Vec<Candidate>, now: Millis) {
        /// Far more than a search leaves behind among honest nodes.
        const MAX_UNTRIED: usize = 64;

        let needs_parent = self.needs_parent(now);
        let Some(up) = &mut self.up else { return };
        let parent = up.parent.as_ref().map(|parent| parent.link.peer);
        let shared = parent.filter(|parent| *parent != up.root.peer);
        if path.contains(&self.me) || shared.is_some_and(|parent| path.contains(&parent)) {
            return;
        }
        // The last ones named are standbys, which a node in need tries first. They are on another branch.
        if up.last_new == 0 || !needs_parent {
            self.random.shuffle(&mut candidates);
        }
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
    /// Whether the peer is a child of the publisher, by its own word or by that of the publisher when last asked.
    fn is_top(&self, link: &Peer) -> bool {
        link.path == [self.root.peer, link.peer] || self.is_named_top(&link.peer)
    }

    fn is_named_top(&self, peer: &PeerId) -> bool {
        let root = self.records.get(&self.root.peer);
        root.is_some_and(|root| root.named.contains(peer))
    }

    /// Accuses a child of the publisher that says it is elsewhere. While the stream still flows, it may only be that
    /// the peer has yet to take the place.
    fn wrong(&mut self, peer: PeerId, now: Millis) {
        if self.is_named_top(&peer) && now > self.last_new + FRESH {
            self.records.entry(peer).or_default().wronged_at = Some(now);
            self.has_news = true;
            self.handover.take_if(|(to, _)| to.peer == peer);
        }
    }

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

impl Record {
    fn is_wronged(&self, now: Millis) -> bool {
        self.wronged_at.is_some_and(|at| now < at + ACCUSABLE)
    }
}

impl Parent {
    /// Whether to look for another one. `is_top` if this one is next to the publisher.
    fn is_useless(&self, now: Millis, is_top: bool) -> bool {
        let quiet_since = self.since.max(self.brought.unwrap_or(0));
        let due = match self.withholds_since {
            // It may only just have got there.
            _ if is_top => self.link.moved.max(quiet_since) + PROMPT,
            Some(since) => since.max(quiet_since) + STARVED,
            None => quiet_since + PATIENT,
        };
        self.leaving
            || now > self.link.heard + SILENT
            || now > due.min(quiet_since + PATIENT + STARVED)
            || self.link.path.len() >= MAX_PATH
    }
}
