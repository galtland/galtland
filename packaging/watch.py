# SPDX-License-Identifier: AGPL-3.0-only

"""Opens a link in Chromium as a person would, and waits until the stream has played for five seconds."""

import sys
import time

from selenium import webdriver
from selenium.webdriver.common.by import By

link, picture = sys.argv[1:]
options = webdriver.ChromeOptions()
# The certificate comes from no public authority, and the sandbox wants a desktop's settings.
for argument in ["--headless=new", "--no-sandbox", "--disable-gpu", "--ignore-certificate-errors"]:
    options.add_argument(argument)
browser = webdriver.Chrome(options=options)
browser.get(link)
begun = time.monotonic()
while time.monotonic() - begun < 60:
    button = browser.find_element(By.ID, "begin")
    if button.is_displayed():
        button.click()
    seconds, width = browser.execute_script(
        """const video = document.querySelector("video");
        const { totalVideoFrames, droppedVideoFrames } = video.getVideoPlaybackQuality();
        return [(totalVideoFrames - droppedVideoFrames) / 30, video.videoWidth]"""
    )
    if seconds > 5 and width == 1280:
        print(f"{seconds:.1f} s of pictures shown after {time.monotonic() - begun:.1f} s")
        browser.save_screenshot(picture)
        browser.quit()
        sys.exit()
    time.sleep(0.1)
print(browser.find_element(By.ID, "message").text)
browser.save_screenshot(picture)
sys.exit("nobody could watch")
