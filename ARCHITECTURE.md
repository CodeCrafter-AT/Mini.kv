# Architecture

`elf-header-dump` separates binary ELF parsing from advanced metadata inspection, output formatting, and CLI orchestration:

```text
src/elf_header_dump/
├── __init__.py       # Package version
├── __main__.py       # `python -m elf_header_dump` entry point
├── constants.py      # ELF specification constants, e_machine, OS ABI, types, flags
├── errors.py         # Explicit exception hierarchy and ExitCode enum
├── models.py         # Frozen dataclasses for ElfIdent, ElfHeader, ProgramHeader, etc.
├── parser.py         # Independent ELF32/ELF64 stream parser & offset validator
├── metadata.py       # Optional bounded phdr/shdr/interp/dynamic/symbol inspector
├── formatters.py     # Human-readable, verbose, JSON, and raw hex dump renderers
└── cli.py            # Argument parsing, directory traversal, exit code handling
```

## Design Decisions

1. **Class-Aware Header Reading**: Reads the 16-byte `e_ident` prefix first, validates magic/class/encoding, then reads the remaining 36 bytes (52 total for ELF32) or 48 bytes (64 total for ELF64) with explicit `<` or `>` `struct` formats.
2. **CLI-Independent Parser**: `parser.py` and `metadata.py` have zero imports from `cli.py` or `formatters.py`, allowing reuse as a library.
3. **Bounded Seeks Over Full Reads**: Uses `seek()` + exact-size `read()` calls so multi-gigabyte or sparse ELF binaries are inspected in constant memory.
4. **Separated Advanced Inspection**: Program headers, section headers, interpreter path, dynamic linking entries, and symbol tables live in `metadata.py` and run only when requested (`include_advanced=True`).
