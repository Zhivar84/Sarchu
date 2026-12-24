"""Optional E2E test. Start Sarchu with examples/demo.jsonl in a separate process."""

import argparse
from pathlib import Path
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--screens", type=Path)
    parser.add_argument("--port", default=8790, type=int)
    args = parser.parse_args()
    base = f"http://127.0.0.1:{args.port}"
    with sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path="/usr/bin/chromium")
        for width, height in [(1280, 920), (390, 844)]:
            p = browser.new_page(viewport={"width": width, "height": height})
            errors = []

            def intercept(route):
                if urlparse(route.request.url).netloc != urlparse(base).netloc:
                    errors.append(route.request.url)
                    route.abort()
                else:
                    route.continue_()

            p.route("**/*", intercept)
            p.on("pageerror", lambda e: errors.append(str(e)))
            p.set_default_timeout(5000)

            def check(stage):
                p.evaluate("document.fonts.ready")
                assert p.evaluate("document.body.scrollWidth <= window.innerWidth")
                if args.screens:
                    p.screenshot(path=args.screens / f"{stage}-{width}.png", full_page=True)

            p.goto(base)
            p.wait_for_selector(".topic")
            check("home")
            p.fill("#q", "مقاله درباره مریم میرزاخانی")
            p.press("#q", "Enter")
            p.wait_for_selector(".title")
            assert p.locator(".title").count() == 2
            check("results")
            p.locator(".title").first.click()
            p.wait_for_selector(".similar")
            assert "هندسه" in p.inner_text("#article")
            check("reader")
            p.locator(".similar").first.click()
            p.wait_for_selector("#previous")
            p.click("#previous")
            p.click("#close")
            p.select_option("#lang", "en")
            expect(p.locator(".title")).to_have_count(1)
            assert "Maryam" in p.inner_text(".title")
            p.locator("#suggestions button").first.click()
            p.wait_for_selector(".title")
            p.click("#back")
            p.wait_for_selector(".title")
            p.select_option("#lang", "")
            p.fill("#q", "مریم میرزاخانی کدام مدال را دریافت کرد؟")
            p.press("#q", "Enter")
            p.wait_for_selector("#report button")
            expect(p.locator(".title").first).to_contain_text("میرزاخانی")
            check("partial")
            p.click("#report button")
            p.wait_for_selector("#list h2")
            p.get_by_text("نمایش نتایج نزدیک", exact=True).click()
            p.wait_for_selector("#report button")
            p.fill("#q", "noresultsqzx")
            p.press("#q", "Enter")
            p.wait_for_selector("#list h2")
            p.click("#help")
            p.wait_for_selector("#reader[open]")
            p.keyboard.press("Escape")
            assert not errors, errors
            print(f"{width} OK, zero remote requests")
            p.close()
        browser.close()


if __name__ == "__main__":
    main()
