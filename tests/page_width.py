#!/usr/bin/env python3
"""Does the status page fit the screen? page_width.py URL [screenshot folder]

Opens the page in Chrome at several widths and fails if it can be scrolled sideways, and names the
elements that stick out. Tables that scroll in a box of their own are fine.
Needs: pip install playwright, and Google Chrome (CHROME=/path/to/chrome).
"""
import os
import sys

from playwright.sync_api import sync_playwright

# Everything that ends right of the window, except what lies in a box that scrolls or cuts.
STICKS_OUT = """() => {
  const out = [];
  for (const e of document.querySelectorAll("body *")) {
    const r = e.getBoundingClientRect();
    if (!r.width || r.right <= innerWidth + 1) continue;
    let p = e.parentElement;
    while (p && p !== document.body && getComputedStyle(p).overflowX === "visible") p = p.parentElement;
    if (!p || p === document.body) out.push(`${e.tagName.toLowerCase()}#${e.id} ends at ${Math.round(r.right)} px`);
  }
  return [document.documentElement.scrollWidth, out.slice(0, 10)];
}"""

url, shots = sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None
bad = 0
with sync_playwright() as p:
    chrome = p.chromium.launch(executable_path=os.environ.get("CHROME", "/usr/bin/google-chrome"), args=["--no-sandbox"])
    # small phone, Pixel 8 Pro (412), just below and above each limit in the style sheet, desktop
    for width in (320, 360, 412, 480, 600, 601, 768, 800, 900, 1024, 1150, 1280):
        page = chrome.new_page(viewport={"width": width, "height": 900})
        errors = []
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.goto(url)
        # (not wait_for_function: it uses eval, which the page's security policy forbids)
        for _ in range(100):
            if page.text_content("#phaseText") != "loading…":
                break
            page.wait_for_timeout(100)
        else:
            errors.append("the page never got past 'loading…'")
        page.wait_for_timeout(700)
        wide, out = page.evaluate(STICKS_OUT)
        ok = wide <= width and not errors
        bad += not ok
        print("OK  " if ok else "FAIL", f"{width} px: page is {wide} px wide", *out, *errors, sep="\n       " if not ok else " ")
        if shots:
            page.screenshot(path=f"{shots}/page-{width}.png", full_page=True)
        page.close()
    chrome.close()
sys.exit(bad > 0)
