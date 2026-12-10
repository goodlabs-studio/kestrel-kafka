# -- LICENSE HEADER -------------------------------------------
# SPDX-FileCopyrightText: 2026 GoodLabs Studio
# SPDX-License-Identifier: Apache-2.0
# -- END LICENSE HEADER ---------------------------------------

"""Regression tests of the documentation checks themselves (#267): the guarantees that make a code sample on a page
the file CI runs, and a link on a page a link that resolves. They run in `./gradlew docs` (task docsTest), so a change
that weakens a check fails the documentation build.

Each test builds a small tree in a temporary directory and runs the real script over it; nothing is mocked.
"""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent.parent
REPO = SCRIPTS.parent.parent

SOURCE = "kestrel-consumer-acceptance/src/test/java/Example.java"
GOOD_SOURCE = """class Example {
    // --8<-- [start:the-region]
    int answer() {
        return 42;
    }
    // --8<-- [end:the-region]
}
"""


def run(script, *args):
    return subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / script), *map(str, args)], capture_output=True, text=True
    )


class Tree:
    """A staged tree: snippets-src/ holds canonical sources, the rest are pages."""

    def __init__(self, test):
        self.root = Path(tempfile.mkdtemp(prefix="kestrel-docs-test-"))
        test.addCleanup(lambda: __import__("shutil").rmtree(self.root, ignore_errors=True))

    def write(self, relative, text):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
        return path


def page(include, language="java"):
    return f'# A guide page\n\n```{language}\n--8<-- "{include}"\n```\n'


class SnippetChecks(unittest.TestCase):
    def tree(self, source=GOOD_SOURCE, path=SOURCE):
        tree = Tree(self)
        tree.write(f"snippets-src/{path}", source)
        return tree

    def check(self, tree):
        return run("check_snippets.py", tree.root)

    def test_a_page_that_includes_an_existing_region_passes(self):
        tree = self.tree()
        tree.write("guide/page.md", page(f"{SOURCE}:the-region"))
        result = self.check(tree)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_consumer_application_source_can_be_included(self):
        path = "kestrel-consumer-acceptance/src/main/java/Example.java"
        tree = self.tree(path=path)
        tree.write("guide/page.md", page(path))
        result = self.check(tree)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_missing_region_fails_the_check(self):
        tree = self.tree()
        tree.write("guide/page.md", page(f"{SOURCE}:no-such-region"))
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("snippet region not found", result.stderr)

    def test_a_missing_file_fails_the_check(self):
        tree = self.tree()
        tree.write("guide/page.md", page("kestrel-consumer-acceptance/src/test/java/Nope.java:the-region"))
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("snippet file not found", result.stderr)

    def test_an_unterminated_region_fails_the_check(self):
        tree = self.tree(GOOD_SOURCE.replace("    // --8<-- [end:the-region]\n", ""))
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("is never ended", result.stderr)

    def test_a_duplicated_region_fails_the_check(self):
        tree = self.tree(GOOD_SOURCE + GOOD_SOURCE.replace("class Example", "class Other"))
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("defined more than once", result.stderr)

    def test_a_malformed_marker_fails_the_check(self):
        tree = self.tree(GOOD_SOURCE.replace("[start:the-region]", "[begin:the-region]"))
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("malformed snippet marker", result.stderr)

    def test_a_source_that_ci_does_not_run_fails_the_check(self):
        tree = self.tree(path="somewhere/else/Example.java")
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("not under a root that CI compiles or executes", result.stderr)

    def test_code_written_in_a_guide_page_fails_the_check(self):
        tree = self.tree()
        tree.write("guide/page.md", "# A page\n\n```java\nint answer() { return 42; }\n```\n")
        result = self.check(tree)
        self.assertEqual(result.returncode, 1)
        self.assertIn("never written in the page", result.stderr)

    def test_commands_and_output_may_be_written_in_a_guide_page(self):
        tree = self.tree()
        tree.write("guide/page.md", "# A page\n\n```sh\n./gradlew test\n```\n\n```text\nPASSED\n```\n")
        result = self.check(tree)
        self.assertEqual(result.returncode, 0, result.stderr)


class Extraction(unittest.TestCase):
    """What MkDocs puts on the page is exactly the lines of the region, nothing paraphrased."""

    def render(self, tree, include):
        """The lines the snippets preprocessor puts in place of the include line."""
        import markdown  # installed in the documentation environment

        converter = markdown.Markdown(
            extensions=["pymdownx.snippets"],
            extension_configs={
                "pymdownx.snippets": {
                    "base_path": str(tree.root / "snippets-src"),
                    "check_paths": True,
                    "dedent_subsections": True,
                }
            },
        )
        lines = converter.preprocessors["snippet"].run([f'--8<-- "{include}"'])
        return "\n".join(lines) + "\n"

    def test_an_extracted_region_is_the_source_lines_verbatim(self):
        tree = Tree(self)
        tree.write(f"snippets-src/{SOURCE}", GOOD_SOURCE)
        self.assertEqual(self.render(tree, f"{SOURCE}:the-region"), "int answer() {\n    return 42;\n}\n")

    def test_a_whole_file_is_included_without_its_markers(self):
        tree = Tree(self)
        tree.write(f"snippets-src/{SOURCE}", GOOD_SOURCE)
        without_markers = "".join(l for l in GOOD_SOURCE.splitlines(keepends=True) if "--8<--" not in l)
        self.assertEqual(self.render(tree, SOURCE).rstrip("\n"), without_markers.rstrip("\n"))

    def test_a_missing_file_fails_the_extraction_itself(self):
        tree = Tree(self)
        tree.write(f"snippets-src/{SOURCE}", GOOD_SOURCE)
        with self.assertRaises(Exception):
            self.render(tree, "kestrel-consumer-acceptance/src/test/java/Nope.java:the-region")


class RepositorySnippets(unittest.TestCase):
    """Every include of the real pages resolves in the real sources the build stages."""

    def test_every_listed_source_exists_and_every_include_resolves(self):
        stage = Tree(self)
        listed = [
            line.strip()
            for line in (SCRIPTS.parent / "snippet-sources.txt").read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")
        ]
        self.assertTrue(listed)
        for relative in listed:
            source = REPO / relative
            self.assertTrue(source.is_file(), f"snippet-sources.txt lists a file that does not exist: {relative}")
            stage.write(f"snippets-src/{relative}", source.read_text(encoding="utf-8"))
        docs = REPO / "docs"
        for markdown_file in docs.rglob("*.md"):
            relative = markdown_file.relative_to(docs).as_posix()
            stage.write(relative, markdown_file.read_text(encoding="utf-8"))
        result = run("check_snippets.py", stage.root)
        self.assertEqual(result.returncode, 0, result.stderr)


class LinkChecks(unittest.TestCase):
    def site(self, index_html, **others):
        tree = Tree(self)
        tree.write("index.html", index_html)
        for name, text in others.items():
            tree.write(f"{name}.html", text)
        return tree

    def check(self, tree):
        return run("verify_site.py", tree.root, "--links-only")

    def test_links_and_fragments_that_resolve_pass(self):
        tree = self.site('<a href="other.html#part">x</a><a href="#top">y</a><h1 id="top">t</h1>',
                         other='<h2 id="part">p</h2>')
        result = self.check(tree)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_a_link_to_a_missing_page_fails_the_check(self):
        result = self.check(self.site('<a href="gone.html">x</a>'))
        self.assertEqual(result.returncode, 1)
        self.assertIn("broken link: gone.html", result.stderr)

    def test_a_link_to_a_missing_fragment_fails_the_check(self):
        result = self.check(self.site('<a href="other.html#nope">x</a>', other='<h2 id="part">p</h2>'))
        self.assertEqual(result.returncode, 1)
        self.assertIn("broken fragment: other.html#nope", result.stderr)

    def test_a_missing_fragment_on_the_same_page_fails_the_check(self):
        result = self.check(self.site('<a href="#nope">x</a>'))
        self.assertEqual(result.returncode, 1)
        self.assertIn("broken fragment: #nope", result.stderr)

    def test_a_link_to_a_missing_image_fails_the_check(self):
        result = self.check(self.site('<img src="missing.png">'))
        self.assertEqual(result.returncode, 1)
        self.assertIn("broken link: missing.png", result.stderr)


class HostedChecks(unittest.TestCase):
    BASE = "https://example.org/kestrel/"

    def site(self, canonical=None, location=None, robots="index,follow", description="Kafka testing"):
        tree = Tree(self)
        canonical = self.BASE if canonical is None else canonical
        location = self.BASE if location is None else location
        tree.write("index.html", f'<link rel="canonical" href="{canonical}">'
                   f'<meta name="robots" content="{robots}">'
                   f'<meta name="description" content="{description}">')
        tree.write("sitemap.xml", '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                   f'<url><loc>{location}</loc></url></urlset>')
        return tree

    def check(self, tree):
        return run("verify_site.py", tree.root, "--links-only", "--site-url", self.BASE)

    def test_valid_hosted_site(self):
        result = self.check(self.site())
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_wrong_canonical(self):
        result = self.check(self.site(canonical="https://example.org/"))
        self.assertIn("canonical URL does not match sitemap", result.stderr)
        self.assertEqual(result.returncode, 1)

    def test_wrong_sitemap_base(self):
        result = self.check(self.site(location="https://example.org/"))
        self.assertIn("sitemap URL outside the public site", result.stderr)
        self.assertEqual(result.returncode, 1)

    def test_missing_sitemap(self):
        tree = self.site()
        (tree.root / "sitemap.xml").unlink()
        result = self.check(tree)
        self.assertIn("missing or invalid sitemap.xml", result.stderr)
        self.assertEqual(result.returncode, 1)

    def test_noindex(self):
        result = self.check(self.site(robots="noindex,follow"))
        self.assertIn("sitemap page is noindex", result.stderr)
        self.assertEqual(result.returncode, 1)

    def test_missing_description(self):
        result = self.check(self.site(description=""))
        self.assertIn("required page missing meta description", result.stderr)
        self.assertEqual(result.returncode, 1)

    def test_nonexistent_sitemap_page(self):
        result = self.check(self.site(location=self.BASE + "gone.html"))
        self.assertIn("sitemap URL has no HTML page", result.stderr)
        self.assertEqual(result.returncode, 1)

    def test_a_javadoc_redirect_page_with_a_canonical_need_not_be_in_the_sitemap(self):
        # Javadoc is copied static HTML, not a MkDocs page; newer JDKs give its redirect pages a canonical link.
        tree = self.site()
        tree.write("generated/java/java-api/index.html", "<title>API</title>")
        tree.write("generated/java/java-api/overview-summary.html", '<link rel="canonical" href="index.html">')
        result = self.check(tree)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_an_authored_page_missing_from_the_sitemap_fails_the_check(self):
        tree = self.site()
        tree.write("guide/omitted.html", f'<link rel="canonical" href="{self.BASE}guide/omitted.html">')
        result = self.check(tree)
        self.assertIn("canonical page missing from sitemap", result.stderr)
        self.assertIn("omitted.html", result.stderr)
        self.assertEqual(result.returncode, 1)


CATALOGUE = """# Scenario catalogue reference

!!! warning "An inventory of definitions, not a certification of their execution"
    Listing is not a certification.

## Index of definitions { #index-of-definitions }

**`consumer`** (1 definition)

| Definition | Revision | Purpose |
|---|---|---|
| [`consumer.b`](#consumer-b-r1) | 1 | B. |

**`produce`** (2 definitions)

| Definition | Revision | Purpose |
|---|---|---|
| [`produce.a`](#produce-a-r1) | 1 | A. |
| [`produce.a`](#produce-a-r2) | 2 | A again. |

## What a listing does not establish { #what-a-listing-does-not-establish }

| Property | Established by |
|---|---|
| **Availability** | listed |
| **Backend eligibility** | capabilities |
| **Workload executor eligibility** | operations |
| **Behavioral qualification** | evidence |
| **Real-Kafka conformance** | comparisons |

## Qualification evidence { #qualification-evidence }

None is shown.

## consumer.b — revision 1 { #consumer-b-r1 }

## produce.a — revision 1 { #produce-a-r1 }

## produce.a — revision 2 { #produce-a-r2 }
"""


class CatalogueIndexChecks(unittest.TestCase):
    def check(self, text):
        tree = Tree(self)
        path = tree.write("generated/inventory/catalogue.md", text)
        return run("check_catalogue_index.py", path)

    @staticmethod
    def without(*fragments):
        """The valid page with every line containing one of the fragments removed."""
        kept = [line for line in CATALOGUE.splitlines() if not any(f in line for f in fragments)]
        return chr(10).join(kept) + chr(10)

    def test_an_index_that_matches_its_entries_passes(self):
        result = self.check(CATALOGUE)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_an_entry_missing_from_the_index_fails_the_check(self):
        result = self.check(self.without("| [`produce.a`](#produce-a-r2)").replace("(2 definitions)", "(1 definition)"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("not indexed", result.stderr)

    def test_an_index_link_to_no_entry_fails_the_check(self):
        result = self.check(CATALOGUE.replace("](#consumer-b-r1)", "](#consumer-b-r9)"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("no such entry", result.stderr)

    def test_entries_out_of_order_fail_the_check(self):
        first = "## consumer.b — revision 1 { #consumer-b-r1 }"
        result = self.check(self.without(first) + chr(10) + first + chr(10))
        self.assertEqual(result.returncode, 1)
        self.assertIn("not ordered", result.stderr)

    def test_index_rows_swapped_within_a_namespace_fail_the_check(self):
        first = "| [`produce.a`](#produce-a-r1) | 1 | A. |"
        second = "| [`produce.a`](#produce-a-r2) | 2 | A again. |"
        swapped = CATALOGUE.replace(first, "@@").replace(second, first).replace("@@", second)
        result = self.check(swapped)
        self.assertEqual(result.returncode, 1)
        self.assertIn("index rows are not ordered", result.stderr)

    def test_a_row_under_the_wrong_namespace_fails_the_check(self):
        result = self.check(CATALOGUE.replace("| [`consumer.b`]", "| [`transaction.b`]"))
        self.assertEqual(result.returncode, 1)

    def test_a_page_that_omits_one_of_the_five_properties_fails_the_check(self):
        result = self.check(self.without("**Behavioral qualification**"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("Behavioral qualification", result.stderr)

    def test_a_page_that_does_not_deny_certification_fails_the_check(self):
        result = self.check(CATALOGUE.replace("not a certification", "complete"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("not a certification", result.stderr)

if __name__ == "__main__":
    unittest.main()
