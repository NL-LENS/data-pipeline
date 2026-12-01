import struct
from pathlib import Path
from typing import Literal

SavCompression = Literal["none", "row", "zlib"]

MIN_LEN_SAV = 176
SAV_LAYOUT_BIG_ENDIAN = 3
SAV_LAYOUT_LITTLE_ENDIAN = 2


def sav_compression(filepath: Path) -> str:
    """Check compression type of sav file."""
    with filepath.open("rb") as f:
        header = f.read(MIN_LEN_SAV)

    if len(header) < MIN_LEN_SAV:
        msg = "File too short to be a .sav file"
        raise ValueError(msg)

    magic = header[0:4]
    if magic not in (b"$FL2", b"$FL3"):
        msg = f"Not a sav file (magic={magic!r}): {filepath}"
        raise ValueError(msg)

    layout_le = struct.unpack("<i", header[64:68])[0]
    layout_be = struct.unpack(">i", header[64:68])[0]
    if layout_le == SAV_LAYOUT_LITTLE_ENDIAN:
        endian = "<"
    elif layout_be == SAV_LAYOUT_BIG_ENDIAN:
        endian = ">"
    else:
        msg = f"Unknown sav layout code: {layout_le=}, {layout_be=}"
        raise ValueError(msg)

    compression = struct.unpack(f"{endian}i", header[72:76])[0]

    try:
        return {0: "none", 1: "row", 2: "zlib"}[compression]
    except KeyError:
        msg = f"Unknown sav compression value: {compression}"
        raise ValueError(msg) from None


if __name__ == "__main__":
    filename = Path("G:/Spolis/SPOLISBUS/SPOLISBUS2015V4.sav")
    print(f"{filename}: sav_compression(filename)")  # noqa: T201
