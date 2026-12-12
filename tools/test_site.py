import re
import tempfile
import unittest
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import patch

import build_site
from build_site import (
    GUIDE_PAGES,
    MODULES,
    ROOT,
    code_html,
    doc_jars,
    html_filename,
    inline,
    layout,
    local_link_error,
    markdown,
    target,
)


class Tags(HTMLParser):
    def __init__(self, source):
        super().__init__()
        self.tags = []
        self.feed(source)

    def handle_starttag(self, tag, attrs):
        self.tags.append(tag)


class SiteTests(unittest.TestCase):
    def test_compatibility_matrix_has_table_structure(self):
        source = (Path(__file__).resolve().parents[1] / "docs/compatibility.md").read_text()
        tags = Tags(markdown(source)).tags
        self.assertIn("table", tags)
        self.assertIn("th", tags)
        self.assertIn("td", tags)

    def test_emphasis_preserves_literal_code(self):
        self.assertEqual(
            inline("**important** and `**literal**`"),
            "<strong>important</strong> and <code>**literal**</code>",
        )

    def test_links_escape_once_and_preserve_external_markdown(self):
        self.assertEqual(
            target("https://example.org/doc.md?q=1&x=2"), "https://example.org/doc.md?q=1&x=2"
        )
        self.assertEqual(target("README.md#install"), "index.html#install")
        self.assertIn("q=1&amp;x=2", inline("[link](https://example.org/?q=1&x=2)"))
        self.assertNotIn("&amp;amp;", inline("[link](https://example.org/?q=1&x=2)"))

    def test_malformed_table_and_fence_fail_explicitly(self):
        for source in ("| A |\n| invalid |", "| A |\n| --- |\n| one | two |", "```scala\nx"):
            with self.subTest(source=source), self.assertRaises(ValueError):
                markdown(source)

    def test_table_at_end_closes_before_returning(self):
        self.assertTrue(markdown("| A |\n| --- |\n| **B** |").endswith("</table></div>"))

    def test_nested_pages_resolve_links_from_their_source_directory(self):
        page = "guides/read-version-and-scenes"
        self.assertEqual(
            target("../architecture.md#requests-and-event-dispatch", page),
            "architecture.html#requests-and-event-dispatch",
        )
        self.assertEqual(
            target("../../README.md", page),
            "https://github.com/worxbend/obs-websocket-client/blob/main/README.md",
        )
        self.assertEqual(
            target("../decisions/001-library-boundaries.md", page),
            "decisions/001-library-boundaries.html",
        )
        self.assertEqual(
            target("#running-the-examples", page),
            "guides/read-version-and-scenes.html#running-the-examples",
        )

    def test_companion_source_is_embedded_verbatim_and_scoped(self):
        path = "examples/src/com/worxbend/obs/websocket/client/examples/Quickstart.scala"
        result = code_html("scala file=" + path, [])
        self.assertIn("object Quickstart:", result)
        self.assertIn("def discover(session: ObsSession)", result)
        for invalid in (
            "../outside.scala",
            "core/src/Other.scala",
            "examples/src/../../build.mill",
        ):
            with self.subTest(path=invalid), self.assertRaises(ValueError):
                code_html("scala file=" + invalid, [])
        with self.assertRaises(ValueError):
            code_html("scala file=" + path, ["unverified duplicate"])

    def test_architecture_diagrams_match_sources_and_reject_stale_assets(self):
        source = (ROOT / "docs/architecture.md").read_text()
        diagrams = re.findall(r"```mermaid\n(.*?)\n```", source, re.S)
        self.assertEqual(len(diagrams), 5)
        for diagram in diagrams:
            with self.subTest(digest=sha256(diagram.encode()).hexdigest()):
                self.assertIn(
                    '<img src="assets/architecture/', code_html("mermaid", diagram.splitlines())
                )
                changed_lines = (diagram + "\n%% changed").splitlines()
                with self.assertRaises(ValueError):
                    code_html("mermaid", changed_lines)
        with self.assertRaises(ValueError):
            code_html("mermaid", ["%% asset: ../outside.svg", "flowchart LR"])

    def test_frontmatter_renders_title_without_metadata(self):
        result = markdown('---\nid: read-scenes\ntitle: "Read scenes"\n---\n\nRead OBS.')
        self.assertIn("<h1>Read scenes</h1>", result)
        self.assertNotIn("id: read-scenes", result)
        with self.assertRaises(ValueError):
            markdown("---\nid: missing-title\n---\nBody")

    def test_heading_requires_space_and_levels_clamp_to_six(self):
        result = markdown("#tag stays text\n####### Deep")
        self.assertIn("<p>#tag stays text</p>", result)
        self.assertIn('<h6 id="deep">Deep</h6>', result)
        self.assertNotIn("<h7", result)

    def test_link_target_allows_one_level_of_nested_parentheses(self):
        url = "https://en.wikipedia.org/wiki/OBS_(disambiguation)"
        self.assertIn(f'href="{url}"', inline(f"[OBS]({url})"))

    def test_html_filename_maps_readme_to_index_and_preserves_other_slugs(self):
        self.assertEqual(html_filename("README"), "index.html")
        self.assertEqual(html_filename("guides/backends"), "guides/backends.html")
        self.assertEqual(GUIDE_PAGES["docs/README.md"], "index.html")
        self.assertEqual(GUIDE_PAGES["docs/guides/backends.md"], "guides/backends.html")

    def test_layout_renders_guide_and_module_links_with_expected_skip_target(self):
        html = layout("Home", "README", "<p>Body</p>")
        self.assertIn('<a class="skip" href="index.html#content">', html)
        self.assertIn('<a href="index.html" aria-current="page">Home</a>', html)
        for module in MODULES:
            self.assertIn(f'<a href="api/{module}/index.html">{module} API</a>', html)

        not_found = layout("Page not found", "README", "<p>Missing</p>", "404.html")
        self.assertIn('<a class="skip" href="404.html#content">', not_found)

    def test_doc_jars_accepts_all_modules_and_rejects_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            args = []
            for module in MODULES:
                jar = Path(directory) / f"{module}.jar"
                jar.write_bytes(b"")
                args.append(f"{module}={jar}")
            resolved = doc_jars(args)
            self.assertEqual(set(resolved), set(MODULES))
            with self.assertRaises(SystemExit):
                doc_jars(args[:-1])

    def test_local_link_error_rejects_links_escaping_site_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            site = root / "out/site"
            guide = site / "index.html"
            scaladoc_dir = site / "api/core"
            scaladoc = scaladoc_dir / "index.html"
            sibling_dir = root / "out/site-elsewhere"
            outside = root / "build.mill"
            outside.write_text("// outside\n")
            sibling_dir.mkdir(parents=True)
            (sibling_dir / "secret.html").write_text("<p>sibling</p>")
            scaladoc_dir.mkdir(parents=True)
            guide.write_text("<p>guide</p>")
            (site / "architecture.html").write_text("<p>arch</p>")
            scaladoc.write_text("<p>api</p>")
            (scaladoc_dir / "other.html").write_text("<p>other</p>")
            (site / "escaped-link.html").symlink_to(outside)

            with patch.object(build_site, "OUT", site):
                for page, link, uses_site_base in (
                    (guide, "architecture.html", True),
                    (guide, "/obs-websocket-client/architecture.html", True),
                    (guide, "#section", True),
                    (guide, "https://example.com/doc", True),
                    (scaladoc, "other.html", False),
                    (scaladoc, "../core/other.html", False),
                ):
                    with self.subTest(valid=(page.name, link)):
                        self.assertIsNone(local_link_error(page, link, uses_site_base))

                missing = local_link_error(guide, "missing.html", True)
                self.assertIsNotNone(missing)
                self.assertIn("missing", missing)

                escaped_base = local_link_error(guide, "/other/page.html", True)
                self.assertIsNotNone(escaped_base)
                self.assertIn("escapes", escaped_base)

                for page, link, uses_site_base in (
                    (guide, "../../build.mill", True),
                    (guide, "/obs-websocket-client/../../build.mill", True),
                    (scaladoc, "../../../../build.mill", False),
                    (guide, "../site-elsewhere/secret.html", True),
                    (guide, "/obs-websocket-client/../site-elsewhere/secret.html", True),
                    (guide, "../../nonexistent.html", True),
                    (guide, "escaped-link.html", True),
                ):
                    with self.subTest(escaping=(page.name, link)):
                        error = local_link_error(page, link, uses_site_base)
                        self.assertIsNotNone(error)
                        self.assertIn("escapes", error)
