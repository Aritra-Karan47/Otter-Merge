import asyncio
import json
import threading

import pytest
from werkzeug.serving import make_server

import app as otter_app


@pytest.fixture(scope="module")
def live_url():
    server = make_server("127.0.0.1", 0, otter_app.app, threaded=True)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()


def make_file_payload(name):
    return {"name": name, "mimeType": "application/pdf", "buffer": b"%PDF-1.4\n%test\n"}


@pytest.mark.browser
def test_upload_queue_does_not_stall_on_sequential_add(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            release_first = asyncio.Event()
            upload_calls = []

            async def handle_upload(route):
                idx = len(upload_calls) + 1
                upload_calls.append(idx)
                if idx <= 2:
                    await release_first.wait()
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": f"00000000-0000-4000-8000-00000000000{idx}",
                            "filename": f"f{idx}.pdf",
                            "pages": idx,
                            "expires_in": 3600,
                        }
                    ),
                )

            await page.route("**/api/upload", handle_upload)
            await page.goto(f"{live_url}/app")

            # First two files upload concurrently (UPLOAD_CONCURRENCY = 2); third waits
            await page.set_input_files(
                "#picker",
                [make_file_payload("first.pdf"), make_file_payload("second.pdf")],
            )
            await page.locator(".item.uploading").nth(1).wait_for(timeout=3000)

            await page.set_input_files("#picker", [make_file_payload("third.pdf")])
            await page.locator(".item .meta", has_text="Waiting…").wait_for(timeout=3000)

            # Release concurrent uploads; queued third file drains automatically
            release_first.set()
            await page.locator(".item.done").nth(2).wait_for(timeout=5000)
            assert await page.locator(".item .meta", has_text="Waiting…").count() == 0
            assert not await page.locator("#merge").is_disabled()
            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_reorder_abort_and_merge_flow(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            counter = {"n": 0}
            merged_payload = {}

            async def handle_upload(route):
                counter["n"] += 1
                n = counter["n"]
                if n == 1:
                    await asyncio.sleep(0.4)
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": f"00000000-0000-4000-8000-00000000000{n}",
                            "filename": f"file{n}.pdf",
                            "pages": 1,
                            "expires_in": 3600,
                        }
                    ),
                )

            async def handle_merge(route):
                merged_payload.update(route.request.post_data_json)
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "download_token": "tok123",
                            "download_url": "/api/download/tok123",
                            "pages": 2,
                            "cached": False,
                            "expires_in": 900,
                        }
                    ),
                )

            await page.route("**/api/upload", handle_upload)
            await page.route(
                "**/api/upload/*",
                lambda r: r.fulfill(status=200, content_type="application/json", body='{"deleted": true}'),
            )
            await page.route("**/api/merge", handle_merge)
            await page.goto(f"{live_url}/app")

            # Add slow file1 + queued file2, remove file1 while uploading, add file3
            await page.set_input_files("#picker", [make_file_payload("one.pdf"), make_file_payload("two.pdf")])
            await page.locator('button[aria-label="Remove one.pdf"]').click()
            await page.set_input_files("#picker", [make_file_payload("three.pdf")])

            await page.locator(".item.done").nth(1).wait_for(timeout=5000)

            # Move three.pdf up before two.pdf
            await page.locator('button[aria-label="Move three.pdf up"]').click()
            await page.locator("#merge").click()

            await page.locator("#download").wait_for(state="visible", timeout=3000)
            assert await page.locator("#download").get_attribute("href") == "/api/download/tok123"
            assert "left)" in await page.locator("#countdown").inner_text()
            assert merged_payload["file_ids"] == [
                "00000000-0000-4000-8000-000000000003",
                "00000000-0000-4000-8000-000000000002",
            ]
            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_ttl_expiry_and_reupload_recovery(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            counter = {"n": 0}

            async def handle_upload(route):
                counter["n"] += 1
                n = counter["n"]
                # First pair expires in 1s; re-uploads get 3600s
                ttl = 1 if n <= 2 else 3600
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": f"00000000-0000-4000-8000-00000000000{n}",
                            "filename": f"f{n}.pdf",
                            "pages": 1,
                            "expires_in": ttl,
                        }
                    ),
                )

            async def handle_merge(route):
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "download_token": "shorttok",
                            "download_url": "/api/download/shorttok",
                            "pages": 2,
                            "cached": False,
                            "expires_in": 1,
                        }
                    ),
                )

            await page.route("**/api/upload", handle_upload)
            await page.route(
                "**/api/upload/*",
                lambda r: r.fulfill(status=200, content_type="application/json", body='{"deleted": true}'),
            )
            await page.route("**/api/merge", handle_merge)
            await page.goto(f"{live_url}/app")

            await page.set_input_files("#picker", [make_file_payload("a.pdf"), make_file_payload("b.pdf")])
            await page.locator(".item.done").nth(1).wait_for(timeout=5000)
            await page.locator("#merge").click()
            await page.locator("#download").wait_for(state="visible", timeout=3000)

            # Wait for 1s TTL timers on both uploads and download link
            await page.locator("#expired-prompt").wait_for(state="visible", timeout=5000)
            await page.locator("#download").wait_for(state="hidden", timeout=5000)
            assert await page.locator(".item.expired").count() == 2
            assert "24 hours" in await page.locator("#expired-msg").inner_text()

            # Click "Re-upload expired" and verify both recover to done
            await page.locator("#reupload-all").click()
            await page.locator(".item.done").nth(1).wait_for(timeout=5000)
            assert await page.locator("#expired-prompt").is_hidden()
            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_retry_drag_reorder_dropzone_and_25mb_summary(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            attempts = {"n": 0}
            merged_payload = {}

            async def handle_upload(route):
                attempts["n"] += 1
                n = attempts["n"]
                if n == 1:
                    await route.fulfill(
                        status=500,
                        content_type="application/json",
                        body=json.dumps({"error": "Temporary upload error."}),
                    )
                    return
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": f"00000000-0000-4000-8000-00000000000{n}",
                            "filename": f"file{n}.pdf",
                            "pages": 3,
                            "expires_in": 3600,
                        }
                    ),
                )

            async def handle_merge(route):
                merged_payload.update(route.request.post_data_json)
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "download_token": "tokdrag",
                            "download_url": "/api/download/tokdrag",
                            "pages": 6,
                            "cached": False,
                            "expires_in": 900,
                        }
                    ),
                )

            await page.route("**/api/upload", handle_upload)
            await page.route(
                "**/api/upload/*",
                lambda r: r.fulfill(status=200, content_type="application/json", body='{"deleted": true}'),
            )
            await page.route("**/api/merge", handle_merge)
            await page.goto(f"{live_url}/app")

            # Issue #7: child elements of #drop have pointer-events: none
            pe = await page.locator("#drop strong").evaluate("el => getComputedStyle(el).pointerEvents")
            assert pe == "none"

            # Issue #9: failed upload displays Retry button and recovers on click
            await page.set_input_files("#picker", [make_file_payload("first.pdf")])
            await page.locator('button[aria-label="Retry first.pdf"]').wait_for(state="visible", timeout=3000)
            await page.locator('button[aria-label="Retry first.pdf"]').click()
            await page.locator(".item.done").nth(0).wait_for(timeout=3000)

            # Add second file, check #summary, drag-reorder second before first (#10), then merge
            await page.set_input_files("#picker", [make_file_payload("second.pdf")])
            await page.locator(".item.done").nth(1).wait_for(timeout=3000)
            assert "6 selected pages" in await page.locator("#summary").inner_text()

            await page.locator("#list .item").nth(1).drag_to(page.locator("#list .item").nth(0))
            await page.locator("#merge").click()
            await page.locator("#download").wait_for(state="visible", timeout=3000)
            assert merged_payload["file_ids"] == [
                "00000000-0000-4000-8000-000000000003",
                "00000000-0000-4000-8000-000000000002",
            ]

            # Issue #8: dropping >25MB combined disables #merge with warning in #summary
            await page.locator("#clear").click()
            await page.evaluate(
                """() => {
                    const dt = new DataTransfer();
                    const big = new ArrayBuffer(3.8 * 1024 * 1024);
                    for (let i = 0; i < 7; i++) {
                        dt.items.add(
                            new File([big], `big${i}.pdf`, { type: "application/pdf" })
                        );
                    }
                    const dropEl = document.getElementById("drop");
                    dropEl.dispatchEvent(
                        new DragEvent("drop", { bubbles: true, dataTransfer: dt })
                    );
                }"""
            )
            await page.locator(".item.done").nth(6).wait_for(timeout=10000)
            assert (
                "Exceeds 25 MB" in await page.locator("#summary").inner_text()
                or "exceeds the 25 MB" in await page.locator("#summary").inner_text()
            )
            assert await page.locator("#merge").is_disabled()
            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_issue70_preview_select_reorder_and_merge(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            merged_payload = {}

            async def handle_upload(route):
                raw = route.request.post_data_buffer or b""
                n = 1 if b"alpha.pdf" in raw else 2
                pages = 4 if n == 1 else 3
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": f"00000000-0000-4000-8000-00000000000{n}",
                            "filename": f"doc{n}.pdf",
                            "pages": pages,
                            "expires_in": 3600,
                        }
                    ),
                )

            async def handle_merge(route):
                merged_payload.update(route.request.post_data_json)
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "download_token": "tokpages",
                            "download_url": "/api/download/tokpages",
                            "pages": 5,
                            "cached": False,
                            "expires_in": 900,
                        }
                    ),
                )

            await page.route("**/api/upload", handle_upload)
            await page.route(
                "**/api/upload/*",
                lambda r: r.fulfill(status=200, content_type="application/json", body='{"deleted": true}'),
            )
            await page.route("**/api/merge", handle_merge)
            await page.goto(f"{live_url}/app")

            await page.set_input_files("#picker", [make_file_payload("alpha.pdf"), make_file_payload("beta.pdf")])
            await page.locator(".item.done").nth(1).wait_for(timeout=5000)

            # Open Preview modal for alpha.pdf (4 pages)
            await page.locator('button[aria-label="Preview and select pages for alpha.pdf"]').click()
            await page.locator("#preview-modal").wait_for(state="visible", timeout=3000)
            assert await page.locator("#preview-grid .page-card.selected").count() == 4
            assert await page.locator("#preview-grid .page-card.selected .order-badge").first.inner_text() == "#1"

            # Deselect page 2, move page 4 earlier -> order [1, 4, 3]
            await page.locator('input[aria-label="Select page 2"]').uncheck()
            assert "3 of 4 pages selected" in await page.locator("#preview-subtitle").inner_text()
            await page.locator('button[aria-label="Move page 4 earlier"]').click()
            assert await page.locator("#page-range").input_value() == "1, 4, 3"

            # Invalid range shows error, then valid range "4, 1" applies
            await page.locator("#page-range").fill("99")
            await page.locator("#apply-range").click()
            await page.locator("#range-error").wait_for(state="visible", timeout=2000)

            await page.locator("#page-range").fill("4, 1")
            await page.locator("#apply-range").click()
            assert await page.locator("#range-error").is_hidden()
            assert "2 of 4 pages selected" in await page.locator("#preview-subtitle").inner_text()

            await page.locator("#preview-close").click()
            assert await page.locator("#preview-modal").is_hidden()
            assert "5 selected pages" in await page.locator("#summary").inner_text()

            # Merge sends structured files payload with chosen page order
            await page.locator("#merge").click()
            await page.locator("#download").wait_for(state="visible", timeout=3000)
            assert merged_payload["files"] == [
                {"file_id": "00000000-0000-4000-8000-000000000001", "pages": [4, 1]},
                {"file_id": "00000000-0000-4000-8000-000000000002", "pages": [1, 2, 3]},
            ]
            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_frontend_enhancements_tooltips_spinner_dups_shortcuts_and_404(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            counter = {"n": 0}
            gate_first = asyncio.Event()
            merge_calls = []

            async def handle_upload(route):
                counter["n"] += 1
                n = counter["n"]
                if n == 1:
                    await gate_first.wait()
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": f"00000000-0000-4000-8000-00000000000{n}",
                            "filename": f"doc{n}.pdf",
                            "pages": 2,
                            "expires_in": 3600,
                        }
                    ),
                )

            async def handle_merge(route):
                merge_calls.append(route.request.post_data_json)
                if len(merge_calls) == 1:
                    await route.fulfill(
                        status=404,
                        content_type="application/json",
                        body=json.dumps({"error": "Uploaded file expired."}),
                    )
                    return
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "download_token": "tokcustom",
                            "download_url": "/api/download/tokcustom",
                            "pages": 4,
                            "cached": False,
                            "expires_in": 900,
                        }
                    ),
                )

            await page.route("**/api/upload", handle_upload)
            await page.route(
                "**/api/upload/*",
                lambda r: r.fulfill(status=200, content_type="application/json", body='{"deleted": true}'),
            )
            await page.route("**/api/merge", handle_merge)
            await page.goto(f"{live_url}/app")

            # #23 idle beforeunload does not cancel
            assert await page.evaluate("window.dispatchEvent(new Event('beforeunload', {cancelable: true}))") is True

            drop_file_js = """(name) => {
                const dt = new DataTransfer();
                const opts = { type: "application/pdf", lastModified: 1700000000000 };
                dt.items.add(new File(["%PDF-1.4\\n%test\\n"], name, opts));
                const drop = document.getElementById("drop");
                const ev = new DragEvent("drop", { bubbles: true, cancelable: true, dataTransfer: dt });
                drop.dispatchEvent(ev);
            }"""

            # #21 uploading class + #19 tooltip title + filename display cap + #23 active beforeunload guard
            long_name = "very-long-quarterly-financial-statement-report-2026.pdf"
            await page.evaluate(drop_file_js, long_name)
            await page.locator(".item.uploading").wait_for(state="visible", timeout=3000)
            name_el = page.locator(".item .name").first
            assert await name_el.get_attribute("title") == long_name
            displayed_name = await name_el.inner_text()
            assert len(displayed_name) <= 42 and displayed_name.endswith("….pdf")
            assert await page.evaluate("window.dispatchEvent(new Event('beforeunload', {cancelable: true}))") is False
            gate_first.set()
            await page.locator(".item.done").first.wait_for(timeout=3000)

            # #22 duplicate file warning keeps merge possible without failing upload
            await page.evaluate(drop_file_js, long_name)
            await page.locator(".item.done").nth(1).wait_for(timeout=3000)
            assert "already in the list" in await page.locator("#status-text").inner_text()

            # #25 Delete key on a third focused item removes it
            await page.set_input_files("#picker", [make_file_payload("extra.pdf")])
            await page.locator(".item.done").nth(2).wait_for(timeout=3000)
            assert await page.locator(".item").count() == 3
            await page.locator(".item").nth(2).focus()
            await page.keyboard.press("Delete")
            assert await page.locator(".item").count() == 2

            # #20 custom filename + #24 /api/merge 404 marks items expired
            await page.locator("#output-name").fill("custom-bundle.pdf")
            await page.locator("#merge").click()
            await page.locator("#expired-prompt").wait_for(state="visible", timeout=3000)
            assert await page.locator(".item.expired").count() == 2
            assert await page.locator("#merge").is_disabled()
            assert merge_calls[0]["filename"] == "custom-bundle.pdf"

            # Re-upload and trigger merge with Ctrl+Enter (#25)
            await page.locator("#reupload-all").click()
            await page.locator(".item.done").nth(1).wait_for(timeout=5000)
            await page.locator("#output-name").focus()
            await page.keyboard.press("Control+Enter")
            await page.locator("#download").wait_for(state="visible", timeout=3000)
            assert merge_calls[1]["filename"] == "custom-bundle.pdf"

            # Merged PDF preview modal opens with inline=1 URL and closes cleanly
            await page.locator("#preview-merged").wait_for(state="visible", timeout=3000)
            await page.route(
                "**/api/download/tokcustom?inline=1",
                lambda r: r.fulfill(status=200, content_type="text/html", body="<p>preview</p>"),
            )
            await page.locator("#preview-merged").click()
            await page.locator("#merged-preview-modal").wait_for(state="visible", timeout=3000)
            assert "custom-bundle.pdf" in await page.locator("#merged-preview-subtitle").inner_text()
            assert "4 pages" in await page.locator("#merged-preview-subtitle").inner_text()
            assert (
                await page.locator("#merged-preview-frame").get_attribute("src") == "/api/download/tokcustom?inline=1"
            )
            assert await page.locator("#merged-open-tab").get_attribute("href") == "/api/download/tokcustom?inline=1"
            assert await page.locator("#merged-modal-download").get_attribute("href") == "/api/download/tokcustom"
            await page.keyboard.press("Escape")
            assert await page.locator("#merged-preview-modal").is_hidden()
            assert await page.locator("#merged-preview-frame").get_attribute("src") is None

            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_auth_ui_workspace_hydration_and_remote_delete(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            state = {"logged_in": True}
            deleted_ids = []

            async def handle_me(route):
                if state["logged_in"]:
                    await route.fulfill(
                        status=200,
                        content_type="application/json",
                        body=json.dumps({"user": {"id": "u1", "email": "otter@example.com"}}),
                    )
                else:
                    await route.fulfill(
                        status=401,
                        content_type="application/json",
                        body=json.dumps({"error": "Authentication required."}),
                    )

            async def handle_files(route):
                if state["logged_in"]:
                    await route.fulfill(
                        status=200,
                        content_type="application/json",
                        body=json.dumps(
                            {
                                "uploads": [
                                    {
                                        "file_id": "00000000-0000-4000-8000-000000000099",
                                        "filename": "saved.pdf",
                                        "file_size": 2048,
                                        "pages": 3,
                                        "expires_in": 3600,
                                    }
                                ],
                                "merged": [],
                            }
                        ),
                    )
                else:
                    await route.fulfill(status=401, content_type="application/json", body="{}")

            async def handle_login(route):
                state["logged_in"] = True
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps({"user": {"id": "u1", "email": "otter@example.com"}}),
                )

            async def handle_logout(route):
                state["logged_in"] = False
                await route.fulfill(status=200, content_type="application/json", body='{"ok": true}')

            async def handle_upload(route):
                if not state["logged_in"]:
                    await route.fulfill(
                        status=401,
                        content_type="application/json",
                        body=json.dumps({"error": "Authentication required."}),
                    )
                    return
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "file_id": "00000000-0000-4000-8000-000000000100",
                            "filename": "queued.pdf",
                            "pages": 1,
                            "expires_in": 3600,
                        }
                    ),
                )

            async def handle_delete(route):
                deleted_ids.append(route.request.url.rsplit("/", 1)[-1])
                await route.fulfill(status=200, content_type="application/json", body='{"deleted": true}')

            await page.route("**/api/auth/me", handle_me)
            await page.route("**/api/files", handle_files)
            await page.route("**/api/auth/login", handle_login)
            await page.route("**/api/auth/logout", handle_logout)
            await page.route("**/api/upload", handle_upload)
            await page.route("**/api/upload/*", handle_delete)

            # Hydrates active workspace files on load (#67)
            await page.goto(f"{live_url}/app")
            await page.locator("#auth-logged-in").wait_for(state="visible", timeout=3000)
            assert "otter@example.com" in await page.locator("#user-email").inner_text()
            await page.locator(".item.done", has_text="saved.pdf").wait_for(timeout=3000)

            # Removing hydrated item calls DELETE /api/upload/<id> (#67)
            await page.locator('button[aria-label="Remove saved.pdf"]').click()
            await page.wait_for_timeout(150)
            assert deleted_ids == ["00000000-0000-4000-8000-000000000099"]

            # Logout switches header UI and uploading while logged out triggers login modal (#66)
            await page.locator("#logout-btn").click()
            await page.locator("#auth-logged-out").wait_for(state="visible", timeout=3000)
            await page.set_input_files("#picker", [make_file_payload("queued.pdf")])
            await page.locator("#auth-modal").wait_for(state="visible", timeout=3000)

            # Signing in preserves and automatically uploads queued file
            await page.locator("#auth-email").fill("otter@example.com")
            await page.locator("#auth-password").fill("password123")
            await page.locator("#auth-submit").click()
            await page.locator("#auth-modal").wait_for(state="hidden", timeout=3000)
            await page.locator(".item.done", has_text="queued.pdf").wait_for(timeout=5000)

            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_shared_room_create_join_reorder_and_shared_download(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            state = {
                "order": ["00000000-0000-4000-8000-000000000201", "00000000-0000-4000-8000-000000000202"],
                "merged": False,
                "uploads": {
                    "00000000-0000-4000-8000-000000000201": {
                        "file_id": "00000000-0000-4000-8000-000000000201",
                        "filename": "alice-part.pdf",
                        "file_size": 1024,
                        "pages": 2,
                        "uploaded_by": "alice@example.com",
                        "expires_in": 3600,
                    },
                    "00000000-0000-4000-8000-000000000202": {
                        "file_id": "00000000-0000-4000-8000-000000000202",
                        "filename": "bob-part.pdf",
                        "file_size": 2048,
                        "pages": 3,
                        "uploaded_by": "bob@example.com",
                        "expires_in": 3600,
                    },
                },
            }
            seen_order_patch = []
            seen_merge_body = []

            async def handle_me(route):
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps({"user": {"id": "u-bob", "email": "bob@example.com"}}),
                )

            async def handle_files(route):
                await route.fulfill(status=200, content_type="application/json", body='{"uploads":[],"merged":[]}')

            async def handle_join(route):
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {"room": {"id": "r1", "code": "TEAM8899", "name": "Shared Merge Room", "expires_in": 86400}}
                    ),
                )

            async def handle_room_get(route):
                uploads = [
                    {**state["uploads"][fid], "position": idx}
                    for idx, fid in enumerate(state["order"])
                    if fid in state["uploads"]
                ]
                latest = None
                if state["merged"]:
                    latest = {
                        "merged_id": "m-room-1",
                        "filename": "shared-deck.pdf",
                        "pages": 5,
                        "expires_in": 900,
                        "download_token": "tokroom",
                        "download_url": "/api/download/tokroom",
                    }
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "room": {"id": "r1", "code": "TEAM8899", "name": "Shared Merge Room", "expires_in": 86400},
                            "members": [
                                {"user_id": "u-alice", "email": "alice@example.com", "role": "owner"},
                                {"user_id": "u-bob", "email": "bob@example.com", "role": "member"},
                            ],
                            "uploads": uploads,
                            "merged": [],
                            "latest_merge": latest,
                        }
                    ),
                )

            async def handle_order(route):
                body = route.request.post_data_json
                seen_order_patch.append(body["file_ids"])
                state["order"] = list(body["file_ids"])
                await route.fulfill(status=200, content_type="application/json", body='{"ok": true}')

            async def handle_merge(route):
                seen_merge_body.append(route.request.post_data_json)
                state["merged"] = True
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps(
                        {
                            "download_token": "tokroom",
                            "download_url": "/api/download/tokroom",
                            "pages": 5,
                            "cached": False,
                            "expires_in": 900,
                        }
                    ),
                )

            await page.route("**/api/auth/me", handle_me)
            await page.route("**/api/files", handle_files)
            await page.route("**/api/rooms/TEAM8899/join", handle_join)
            await page.route("**/api/rooms/TEAM8899/order", handle_order)
            await page.route("**/api/rooms/TEAM8899", handle_room_get)
            await page.route("**/api/merge", handle_merge)

            await page.goto(f"{live_url}/app")
            await page.locator("#join-room-code").fill("team8899")
            await page.locator("#join-room-btn").click()

            await page.locator("#room-active").wait_for(state="visible", timeout=3000)
            assert await page.locator("#room-code-label").inner_text() == "TEAM8899"
            assert "2 collaborators" in await page.locator("#room-meta").inner_text()
            await page.locator(".item.done").nth(1).wait_for(timeout=3000)
            assert "by alice@example.com" in await page.locator(".item .meta").first.inner_text()

            # Move bob-part.pdf up -> persists room order via PATCH and merges with room_code
            await page.locator('button[aria-label="Move bob-part.pdf up"]').click()
            await page.wait_for_timeout(150)
            assert seen_order_patch[-1] == [
                "00000000-0000-4000-8000-000000000202",
                "00000000-0000-4000-8000-000000000201",
            ]

            await page.locator("#merge").click()
            await page.locator("#download").wait_for(state="visible", timeout=3000)
            await page.locator("#preview-merged").wait_for(state="visible", timeout=3000)
            assert seen_merge_body[0]["room_code"] == "TEAM8899"
            assert seen_merge_body[0]["file_ids"] == [
                "00000000-0000-4000-8000-000000000202",
                "00000000-0000-4000-8000-000000000201",
            ]

            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_auth_signup_login_concurrent_uploads_and_logout(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            state = {
                "logged_in_email": None,
                "users": {"taken@example.com": "password123"},
                "uploaded": [],
                "logout_calls": 0,
            }
            release_concurrent = asyncio.Event()
            in_flight_uploads = []

            async def handle_me(route):
                if state["logged_in_email"]:
                    await route.fulfill(
                        status=200,
                        content_type="application/json",
                        body=json.dumps({"user": {"id": "u-1", "email": state["logged_in_email"]}}),
                    )
                else:
                    await route.fulfill(
                        status=401,
                        content_type="application/json",
                        body=json.dumps({"error": "Authentication required."}),
                    )

            async def handle_files(route):
                if not state["logged_in_email"]:
                    await route.fulfill(status=401, content_type="application/json", body="{}")
                    return
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps({"uploads": state["uploaded"], "merged": []}),
                )

            async def handle_register(route):
                body = route.request.post_data_json or {}
                email = str(body.get("email") or "").strip().lower()
                pw = str(body.get("password") or "")
                if email in state["users"]:
                    await route.fulfill(
                        status=409,
                        content_type="application/json",
                        body=json.dumps({"error": "An account with this email already exists."}),
                    )
                    return
                state["users"][email] = pw
                state["logged_in_email"] = email
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps({"user": {"id": "u-1", "email": email}}),
                )

            async def handle_login(route):
                body = route.request.post_data_json or {}
                email = str(body.get("email") or "").strip().lower()
                pw = str(body.get("password") or "")
                if state["users"].get(email) != pw:
                    await route.fulfill(
                        status=401,
                        content_type="application/json",
                        body=json.dumps({"error": "Invalid email or password."}),
                    )
                    return
                state["logged_in_email"] = email
                await route.fulfill(
                    status=200,
                    content_type="application/json",
                    body=json.dumps({"user": {"id": "u-1", "email": email}}),
                )

            async def handle_logout(route):
                state["logout_calls"] += 1
                state["logged_in_email"] = None
                await route.fulfill(status=200, content_type="application/json", body='{"ok": true}')

            async def handle_upload(route):
                idx = len(in_flight_uploads) + 1
                in_flight_uploads.append(idx)
                if idx <= 2:
                    await release_concurrent.wait()
                item = {
                    "file_id": f"00000000-0000-4000-8000-00000000030{idx}",
                    "filename": f"doc{idx}.pdf",
                    "file_size": 1024,
                    "pages": 2,
                    "expires_in": 3600,
                }
                state["uploaded"].append(item)
                await route.fulfill(
                    status=201,
                    content_type="application/json",
                    body=json.dumps(item),
                )

            await page.route("**/api/auth/me", handle_me)
            await page.route("**/api/files", handle_files)
            await page.route("**/api/auth/register", handle_register)
            await page.route("**/api/auth/login", handle_login)
            await page.route("**/api/auth/logout", handle_logout)
            await page.route("**/api/upload", handle_upload)

            await page.goto(f"{live_url}/app")
            await page.locator("#auth-logged-out").wait_for(state="visible", timeout=3000)

            # 1. Sign up: duplicate email shows 409 error, new email signs up and closes modal
            await page.locator("#open-register").click()
            await page.locator("#auth-modal").wait_for(state="visible", timeout=3000)
            await page.locator("#auth-email").fill("taken@example.com")
            await page.locator("#auth-password").fill("password123")
            await page.locator("#auth-submit").click()
            await page.locator("#auth-error").wait_for(state="visible", timeout=3000)
            assert "already exists" in await page.locator("#auth-error").inner_text()

            await page.locator("#auth-email").fill("alice@example.com")
            await page.locator("#auth-password").fill("password123")
            await page.locator("#auth-submit").click()
            await page.locator("#auth-modal").wait_for(state="hidden", timeout=3000)
            await page.locator("#auth-logged-in").wait_for(state="visible", timeout=3000)
            assert "alice@example.com" in await page.locator("#user-email").inner_text()

            # 2. Upload 4 PDFs concurrently (2 active uploads in-flight while 2 wait)
            await page.set_input_files(
                "#picker",
                [
                    make_file_payload("doc1.pdf"),
                    make_file_payload("doc2.pdf"),
                    make_file_payload("doc3.pdf"),
                    make_file_payload("doc4.pdf"),
                ],
            )
            await page.locator(".item.uploading").nth(1).wait_for(timeout=3000)
            assert await page.locator(".item.uploading").count() == 2
            assert await page.locator(".item .meta", has_text="Waiting…").count() == 2

            release_concurrent.set()
            await page.locator(".item.done").nth(3).wait_for(timeout=5000)
            assert not await page.locator("#merge").is_disabled()

            # 3. Log out: clears uploaded items and switches header to logged-out state
            await page.locator("#logout-btn").click()
            await page.locator("#auth-logged-out").wait_for(state="visible", timeout=3000)
            assert state["logout_calls"] == 1
            assert await page.locator("#list .item").count() == 0
            assert "Signed out." in await page.locator("#status-text").inner_text()

            # 4. Log in: invalid credentials (401) shows error, valid login hydrates workspace
            await page.locator("#open-login").click()
            await page.locator("#auth-modal").wait_for(state="visible", timeout=3000)
            await page.locator("#auth-email").fill("alice@example.com")
            await page.locator("#auth-password").fill("wrong-pass")
            await page.locator("#auth-submit").click()
            await page.locator("#auth-error").wait_for(state="visible", timeout=3000)
            assert "Invalid email or password" in await page.locator("#auth-error").inner_text()

            await page.locator("#auth-password").fill("password123")
            await page.locator("#auth-submit").click()
            await page.locator("#auth-modal").wait_for(state="hidden", timeout=3000)
            await page.locator("#auth-logged-in").wait_for(state="visible", timeout=3000)
            await page.locator(".item.done").nth(3).wait_for(timeout=5000)
            assert "alice@example.com" in await page.locator("#user-email").inner_text()

            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_multi_user_browser_isolation_with_real_cookies(live_url, monkeypatch):
    from playwright.async_api import async_playwright

    from tests.test_app import FakeDBState
    from tests.test_auth_isolation_concurrency import LockedFakeConn, LockedFakeRedis, LockedFakeS3, make_width_pdf

    fake_redis = LockedFakeRedis()
    fake_s3 = LockedFakeS3()
    fake_db = FakeDBState()
    db_lock = threading.RLock()

    monkeypatch.setattr(otter_app, "AWS_BUCKET", "test-bucket")
    monkeypatch.setattr(otter_app, "AWS_ENDPOINT_URL_S3", "https://s3.example.test")
    monkeypatch.setattr(otter_app, "AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setattr(otter_app, "AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setattr(otter_app, "CRON_SECRET", "cron-secret-123")
    monkeypatch.setattr(otter_app, "_schema_ready", True)
    monkeypatch.setattr(otter_app, "CLEANUP_PROBABILITY", 0.0)
    monkeypatch.setattr(otter_app, "cache", lambda: fake_redis)
    monkeypatch.setattr(otter_app, "s3", lambda: fake_s3)
    monkeypatch.setattr(otter_app, "db", lambda: LockedFakeConn(fake_db, db_lock))

    pdf_a1 = {"name": "alice1.pdf", "mimeType": "application/pdf", "buffer": make_width_pdf([120])}
    pdf_a2 = {"name": "alice2.pdf", "mimeType": "application/pdf", "buffer": make_width_pdf([140])}
    pdf_b1 = {"name": "bob1.pdf", "mimeType": "application/pdf", "buffer": make_width_pdf([220])}
    pdf_b2 = {"name": "bob2.pdf", "mimeType": "application/pdf", "buffer": make_width_pdf([240])}

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            ctx_a = await browser.new_context()
            ctx_b = await browser.new_context()
            page_a = await ctx_a.new_page()
            page_b = await ctx_b.new_page()

            # User A signs up, uploads 2 PDFs concurrently, and merges
            await page_a.goto(f"{live_url}/app")
            await page_a.locator("#open-register").click()
            await page_a.locator("#auth-email").fill("alice-iso@example.com")
            await page_a.locator("#auth-password").fill("password123")
            await page_a.locator("#auth-submit").click()
            await page_a.locator("#auth-logged-in").wait_for(state="visible", timeout=5000)

            await page_a.set_input_files("#picker", [pdf_a1, pdf_a2])
            await page_a.locator(".item.done").nth(1).wait_for(timeout=5000)
            await page_a.locator("#merge").click()
            await page_a.locator("#download").wait_for(state="visible", timeout=5000)
            alice_dl_href = await page_a.locator("#download").get_attribute("href")
            alice_file_ids = await page_a.evaluate(
                "async () => (await (await fetch('/api/files')).json()).uploads.map(u => u.file_id)"
            )
            assert len(alice_file_ids) == 2

            # User B in a separate browser context signs up and sees an empty isolated workspace
            await page_b.goto(f"{live_url}/app")
            await page_b.locator("#open-register").click()
            await page_b.locator("#auth-email").fill("bob-iso@example.com")
            await page_b.locator("#auth-password").fill("password123")
            await page_b.locator("#auth-submit").click()
            await page_b.locator("#auth-logged-in").wait_for(state="visible", timeout=5000)
            assert await page_b.locator("#list .item").count() == 0

            # User B cannot download User A's token or merge User A's file IDs from browser context B
            dl_status = await page_b.evaluate(
                "async (url) => (await fetch(url, {redirect: 'manual'})).status",
                alice_dl_href,
            )
            # Cross-user download returns 404 (not 302 redirect)
            assert dl_status == 404

            merge_status = await page_b.evaluate(
                """async (ids) => {
                    const r = await fetch('/api/merge', {
                        method: 'POST',
                        headers: {'Content-Type': 'application/json'},
                        body: JSON.stringify({file_ids: ids}),
                    });
                    return r.status;
                }""",
                alice_file_ids,
            )
            assert merge_status == 404

            # User B uploads & merges their own PDFs, then logs out
            await page_b.set_input_files("#picker", [pdf_b1, pdf_b2])
            await page_b.locator(".item.done").nth(1).wait_for(timeout=5000)
            await page_b.locator("#merge").click()
            await page_b.locator("#download").wait_for(state="visible", timeout=5000)
            bob_dl_href = await page_b.locator("#download").get_attribute("href")
            assert bob_dl_href != alice_dl_href

            await page_b.locator("#logout-btn").click()
            await page_b.locator("#auth-logged-out").wait_for(state="visible", timeout=5000)
            assert await page_b.locator("#list .item").count() == 0

            await browser.close()

    asyncio.run(_run())


@pytest.mark.browser
def test_landing_page_and_auth_redirect(live_url):
    from playwright.async_api import async_playwright

    async def _run():
        async with async_playwright() as p:
            browser = await p.chromium.launch()
            page = await browser.new_page()

            await page.route(
                "**/api/auth/me",
                lambda r: r.fulfill(status=401, content_type="application/json", body='{"error":"Auth required."}'),
            )

            await page.goto(live_url)
            assert "STATELESS" in await page.locator("h1.hero-title").inner_text()
            assert await page.locator(".brand").inner_text() == "otter-merge"
            body_colors = await page.evaluate(
                "() => { const s = getComputedStyle(document.body); return [s.backgroundColor, s.color]; }"
            )
            assert body_colors == ["rgb(1, 1, 1)", "rgb(249, 254, 253)"]
            landing_brand_font = await page.locator(".brand").evaluate(
                """el => {
                    const s = getComputedStyle(el);
                    return {
                        fontFamily: s.fontFamily,
                        fontSize: s.fontSize,
                        fontWeight: s.fontWeight,
                        letterSpacing: s.letterSpacing,
                        textTransform: s.textTransform,
                    };
                }"""
            )
            assert landing_brand_font["textTransform"] == "none"
            assert await page.locator("#features, #workflow, #security, footer").count() == 0
            assert await page.locator(".otter-portrait").is_visible()
            assert (
                await page.locator("#nav-github").get_attribute("href")
                == "https://github.com/Aritra-Karan47/Otter-Merge"
            )
            assert await page.locator("text=POWERED BY").count() == 0
            assert await page.locator("text=Open Workspace").count() == 0

            # Clicking "Try for Free" redirects to /app?auth=register and opens Create account modal
            await page.locator("#hero-try").click()
            await page.wait_for_url("**/app?auth=register")
            await page.locator("#auth-modal").wait_for(state="visible", timeout=3000)
            assert await page.locator("#auth-modal-title").inner_text() == "Create account"

            app_brand_font = await page.locator("header.head h1").evaluate(
                """el => {
                    const s = getComputedStyle(el);
                    return {
                        fontFamily: s.fontFamily,
                        fontSize: s.fontSize,
                        fontWeight: s.fontWeight,
                        letterSpacing: s.letterSpacing,
                        textTransform: s.textTransform,
                    };
                }"""
            )
            assert landing_brand_font == app_brand_font

            # Going back to / and clicking "Sign in to Otter" opens Sign in modal on /app
            await page.goto(live_url)
            await page.locator("#hero-signin").click()
            await page.wait_for_url("**/app?auth=login")
            await page.locator("#auth-modal").wait_for(state="visible", timeout=3000)
            assert await page.locator("#auth-modal-title").inner_text() == "Sign in"

            await browser.close()

    asyncio.run(_run())
