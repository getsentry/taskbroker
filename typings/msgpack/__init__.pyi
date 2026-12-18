# msgpack ships no type information. This stub covers only the calls this
# repository makes; packb always returns bytes because it never disables
# Packer autoreset.
from typing import Any

def packb(o: object, *, use_bin_type: bool = True) -> bytes: ...
def unpackb(packed: bytes, *, raw: bool = False) -> Any: ...
