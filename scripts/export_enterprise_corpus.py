"""Export the governed local knowledge corpus into an empty directory."""

import argparse
from pathlib import Path

from services.workbench.knowledge_corpus import materialize_corpus


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    materialize_corpus(parser.parse_args().output_dir)
    print("已导出 90 篇制度文档与授权清单。")


if __name__ == "__main__":
    main()
