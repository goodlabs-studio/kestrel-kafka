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


if __name__ == "__main__":
    unittest.main()
