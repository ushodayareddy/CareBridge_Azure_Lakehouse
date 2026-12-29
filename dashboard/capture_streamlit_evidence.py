"""Capture the running app in installed Google Chrome using Playwright."""

import argparse
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

PAGES = {
    "Clinic Performance": "clinic_performance.png",
    "Revenue & Payments": "revenue_payments.png",
    "Data Quality & Reconciliation": "data_quality_reconciliation.png",
    "Clinic Operational Scorecard": "clinic_operational_scorecard.png",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8501")
    parser.add_argument("--output", type=Path, default=Path("Screenshots/Shreya/Gold"))
    args = parser.parse_args()
    for filename in PAGES.values():
        if (args.output / filename).exists():
            parser.error(f"Refusing to overwrite {args.output / filename}")
    args.output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome", headless=True)
        page = browser.new_page(viewport={"width": 1600, "height": 1450}, device_scale_factor=1)
        page.goto(args.url, wait_until="networkidle", timeout=60000)
        for title, filename in PAGES.items():
            page.get_by_test_id("stSidebar").get_by_text(title, exact=True).click()
            expect(page.locator(".cb-title")).to_have_text(title, timeout=60000)
            if title != "Data Quality & Reconciliation":
                page.locator(".js-plotly-plot").first.wait_for(timeout=60000)
            else:
                page.get_by_text("Table reconciliation", exact=True).wait_for(timeout=60000)
            page.evaluate("document.fonts.ready")
            page.wait_for_timeout(1500)
            page.screenshot(path=str(args.output / filename), full_page=True, animations="disabled")
            print(f"Captured {args.output / filename}")
        browser.close()


if __name__ == "__main__":
    main()
