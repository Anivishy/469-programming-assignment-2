import argparse
import random


WORDS = [
    "apple", "river", "cloud", "stone", "forest", "signal", "window", "orange",
    "planet", "silver", "garden", "mirror", "castle", "ocean", "mountain", "paper",
    "lantern", "shadow", "rocket", "meadow", "engine", "bridge", "sunlight", "thunder",
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("output")
    parser.add_argument("--size-mb", type=int, default=1024)
    args = parser.parse_args()

    target_bytes = args.size_mb * 1024 * 1024
    written = 0

    with open(args.output, "w", encoding="utf-8") as f:
        while written < target_bytes:
            line = " ".join(random.choices(WORDS, k=100)) + "\n"
            f.write(line)
            written += len(line.encode("utf-8"))


if __name__ == "__main__":
    main()
