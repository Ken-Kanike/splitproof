#!/usr/bin/env python3
"""Opens the live page in a headless browser and uses it like a visitor would.

It runs every guided run to its end, breaks the code in every way on offer, cuts the network, starts chaos, shares a
run and replays it, at the size of a laptop and of a phone. It fails on any
error or warning in the browser's console, on anything wider than the screen,
and on any verdict other than "consistent" while the code is correct.

    pip install playwright && playwright install chromium
    scripts/build-web.sh && scripts/check_page.py [--url URL] [--shots DIR]
"""

import argparse
import functools
import http.server
import pathlib
import sys
import threading

from playwright.sync_api import sync_playwright

WEB = pathlib.Path(__file__).resolve().parent.parent / "web"
SIZES = {"laptop": (1366, 768, "light", False), "phone": (390, 844, "dark", True)}
RUNS = ["leader", "split", "majority", "catchup"]
BUGS = ["read-without-proof", "answer-before-sync", "ignore-sessions"]


def serve(folder):
    class Quiet(http.server.SimpleHTTPRequestHandler):
        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Quiet, directory=folder))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}/"


def wait(page, condition, seconds=60):
    # Playwright's own wait_for_function uses eval(), which the page's content
    # security policy forbids. That policy is part of what is tested here.
    for _ in range(seconds * 20):
        if page.evaluate(condition):
            return
        page.wait_for_timeout(50)
    raise AssertionError(f"waited {seconds} s for: {condition}")


def check(page, name, scheme, url, shots):
    def shot(what):
        if shots:
            page.screenshot(path=str(shots / f"{name}-{what}.png"))

    def ready():
        wait(page, "document.body.dataset.phase === 'running'", 30)

    def healthy(when):
        status = page.get_attribute("#verdict", "data-status")
        assert status == "consistent", f"{when}: the verdict is {status}: {page.inner_text('#verdict')}"
        wide = page.evaluate("document.documentElement.scrollWidth - document.documentElement.clientWidth")
        assert wide <= 0, f"{when}: the page is {wide}px wider than the screen"

    page.goto(url)
    ready()
    page.wait_for_timeout(3000)
    healthy("at the start")
    shot("start")

    # The button switches the theme, and the choice survives a reload.
    before = page.get_attribute("html", "data-theme")
    assert before == scheme, f"the first theme is {before}, but the system asks for {scheme}"
    page.click("#theme")
    after = page.get_attribute("html", "data-theme")
    assert after != before, "the theme button does nothing"
    page.reload()
    ready()
    assert page.get_attribute("html", "data-theme") == after, "the theme was forgotten"
    page.wait_for_timeout(2000)
    shot("other-theme")
    page.click("#theme")

    page.click("#kill-leader")
    wait(page, "document.querySelector('#headline-title').textContent.includes('4 of 5')", 60)
    shot("killed")
    page.click("#repair")

    page.select_option("#speed", "4")
    for run in RUNS:
        page.click(f"[data-run={run}]")
        parts = set()
        wait(page, "document.querySelector('#headline').dataset.tone === 'run'")
        while page.get_attribute("#headline", "data-tone") == "run":
            text = page.inner_text("#headline-text")
            if text not in parts:
                parts.add(text)
                shot(f"run-{run}-{len(parts)}")
            page.wait_for_timeout(100)
            assert len(parts) < 20
        # The message may still be fading in, so read it whether or not it shows.
        ending = page.text_content("#toast")
        assert "whole run" in ending, f"guided run {run!r} did not reach its end: {ending!r}"
        healthy(f"after guided run {run!r}")
        print(f"  {name}: guided run {run!r} finished in {len(parts)} parts")

    for bug in BUGS:
        page.click(f"[data-bug={bug}]")
        wait(page, "document.querySelector('#trial').dataset.caught === 'true'", 120)
        assert "on purpose" in page.inner_text("#verdict-text"), "the page calls its own trial a real bug"
        shot(f"caught-{bug}")
        print(f"  {name}: {bug!r} was caught after {page.inner_text('#clock')}")
    page.click("#trial-switch")
    page.wait_for_timeout(10000)
    healthy("with correct code in the same trouble")
    shot("correct-code")
    page.click("#trial-end")
    assert not page.is_visible("#trial"), "the trial did not end"
    page.wait_for_timeout(1000)

    page.click("#cut")
    page.click("#cut-now")
    page.wait_for_timeout(3000)
    shot("cut")
    page.click("#cut")
    page.click("#chaos")
    page.wait_for_timeout(9000)
    healthy("after chaos")

    page.fill("#key", "<img src=x onerror=alert(1)>")
    page.fill("#value", "a & b")
    page.click("#request-form button[value=put]")
    page.wait_for_timeout(2000)
    assert page.query_selector("#requests img") is None, "a key was treated as HTML"

    page.evaluate("navigator.clipboard.writeText = (t) => { window.copied = t; return Promise.resolve(); }")
    page.click("#share")
    link = page.evaluate("window.copied")
    page.goto("about:blank")
    page.goto(link)
    ready()
    assert page.is_visible("#replay"), "a shared link did not start a replay"
    page.click("#replay-button")
    wait(page, "document.querySelector('#replay').dataset.state === 'over'", 60)
    text = page.inner_text("#replay-text")
    assert "matched the original" in text, text
    healthy("after a replay")
    print(f"  {name}: shared link of {len(link)} characters replayed exactly")

    page.goto("about:blank")
    page.goto(link[:-3])
    ready()
    text = page.inner_text("#replay-text")
    assert "damaged" in text, "a damaged link was not reported"

    # The page about using the database, reached the way a visitor would.
    page.click(".top a[href='use.html']")
    page.wait_for_selector("#install")
    page.wait_for_timeout(300)
    assert page.get_attribute("html", "data-theme") == scheme, "the second page has another theme"
    wide = page.evaluate("document.documentElement.scrollWidth - document.documentElement.clientWidth")
    assert wide <= 0, f"the second page is {wide}px wider than the screen"
    page.evaluate("navigator.clipboard.writeText = (t) => { window.copied = t; return Promise.resolve(); }")
    page.click(".code .copy")
    assert page.evaluate("window.copied").startswith("git clone"), "the copy button copied something else"
    for anchor in page.eval_on_selector_all("a[href^='#']", "all => all.map((a) => a.getAttribute('href'))"):
        assert page.query_selector(anchor), f"the link {anchor} leads nowhere"
    if shots:
        page.screenshot(path=str(shots / f"{name}-use.png"), full_page=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", help="check this address instead of the local files")
    parser.add_argument("--dir", type=pathlib.Path, default=WEB, help="serve this folder instead of web/")
    parser.add_argument("--shots", type=pathlib.Path, help="save screenshots to this folder")
    options = parser.parse_args()
    url = options.url or serve(options.dir)
    if options.shots:
        options.shots.mkdir(parents=True, exist_ok=True)

    problems = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        for name, (width, height, scheme, touch) in SIZES.items():
            context = browser.new_context(viewport={"width": width, "height": height}, color_scheme=scheme, has_touch=touch)
            page = context.new_page()
            page.on("console", lambda m: problems.append(m.text) if m.type in ("error", "warning") else None)
            page.on("pageerror", lambda e: problems.append(str(e)))
            check(page, name, scheme, url, options.shots)
            context.close()
        browser.close()
    if problems:
        sys.exit("the browser's console is not clean:\n" + "\n".join(problems))
    print("the page works, and the console is clean")


if __name__ == "__main__":
    main()
