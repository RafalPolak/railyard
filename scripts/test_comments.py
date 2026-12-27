"""Everything that Scala code offers to others is explained.

For Python, ruff has a rule for this, and for Java, Checkstyle. For Scala there is no such tool, but
scalafmt gives all files the same shape, so looking at the text is enough.
"""

import re
import unittest
from pathlib import Path

SOURCES = Path(__file__).parents[1] / "jvm"
#: Types and methods, at the top of a file or directly inside of a type
OFFER = re.compile(r"^ {0,2}((?:[a-z]+(?:\[\w+\])? )*)(?:class|trait|object|def) (\w+)")


def unexplained(text: str) -> list[str]:
    """The names without a comment. Private ones need none, overridden ones have it elsewhere."""
    found, explained = [], False
    for line in text.splitlines():
        offer = OFFER.match(line)
        if offer:
            words = offer.group(1).split()
            if not explained and not {"private", "override"} & set(words):
                found.append(offer.group(2))
        # An annotation may stand between a comment and what it explains.
        if not line.lstrip().startswith("@"):
            explained = line.rstrip().endswith("*/")
    return found


class CommentsTest(unittest.TestCase):
    def test_everything_in_scala_is_explained(self):
        files = sorted(SOURCES.glob("*/src/main/scala/**/*.scala"))
        self.assertGreater(len(files), 20)
        found = {str(f.relative_to(SOURCES)): unexplained(f.read_text("utf-8")) for f in files}
        self.assertEqual({name: names for name, names in found.items() if names}, {})

    def test_the_rule_itself(self):
        code = """
/** Explained. */
final case class Good(a: Int) {
  def bad(): Int = 1
  private def hidden(): Int = 2
  override def toString: String = ""
}
private[jobs] object AlsoBad {
  /** Explained. */
  @tailrec
  def good(): Int = 3
}
"""
        self.assertEqual(unexplained(code), ["bad", "AlsoBad"])


if __name__ == "__main__":
    unittest.main()
