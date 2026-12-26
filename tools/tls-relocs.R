# Drop the base relocations that older GNU linkers invent for thread-local offsets.
#
#   Rscript tools/tls-relocs.R <dll>
#
# Windows only, called from src/Makevars.win once the DLL is linked.
#
# Since Rust 1.101 the *-windows-gnu targets keep a thread-local variable in the
# image's own TLS section, and code reaches it by its offset in that section. An
# offset stays the same wherever the DLL is loaded, yet GNU ld before 2.44 records
# a base relocation for it, as if it were an address. Rtools45 has 2.43.1. The fix
# is commit 72cd2c70977943054ff784b7278cef5262288f32 of binutils-gdb, "ld/PE: no
# base relocs for section (relative) ones".
#
# When Windows then loads the DLL anywhere but its preferred address, which is
# always, it adds the distance to every such offset. The first thread-local that is
# used reads somewhere else, and library(icebergr) ends in "A dynamic link library
# (DLL) initialization routine failed".
#
# The invented ones are easy to tell apart. An address in a 64-bit image is 64 bits
# wide, relocation type 10 (DIR64). These are 32 bits wide, type 3 (HIGHLOW), which
# such an image has no other use for: a 32-bit field cannot hold its addresses. Each
# is turned into type 0 (ABSOLUTE), the padding Windows skips. With a linker that
# has the fix, or an older Rust, there are none and the file is not touched.

dll <- commandArgs(TRUE)[[1L]]
image <- readBin(dll, "raw", file.size(dll))

# Offsets are counted from 0, as the PE format documents them.
u16 <- function(at) {
  readBin(image[at + 1:2], "integer", size = 2L, signed = FALSE, endian = "little")
}
u32 <- function(at) sum(u16(at), u16(at + 2) * 65536)

pe <- u32(0x3c)
if (!identical(image[pe + 1:4], as.raw(c(0x50, 0x45, 0, 0)))) {
  stop(dll, " is not a Windows image.")
}
# x86-64 only: ARM64 Windows is linked by lld, which never had this.
if (u16(pe + 4) != 0x8664) quit("no")

optional <- pe + 24
reloc <- list(address = u32(optional + 112 + 5 * 8), size = u32(optional + 112 + 5 * 8 + 4))
sections <- optional + u16(pe + 20) + 40 * (seq_len(u16(pe + 6)) - 1)
from <- vapply(sections, function(at) u32(at + 12), numeric(1))
to <- from + vapply(sections, function(at) u32(at + 16), numeric(1))
holds <- which(from <= reloc$address & reloc$address < to)
if (!reloc$size || length(holds) != 1L) quit("no")
start <- u32(sections[[holds]] + 20) + reloc$address - from[[holds]]

# The table is a run of blocks, one per 4 kB page: the page's address, the
# block's size in bytes, then two bytes per relocation with the type in the top
# four bits.
dropped <- 0L
at <- start
while (at < start + reloc$size) {
  size <- u32(at + 4)
  if (size < 8) break
  count <- (size - 8) / 2
  entries <- readBin(
    image[at + 8 + seq_len(2 * count)], "integer",
    n = count, size = 2L, signed = FALSE, endian = "little"
  )
  bogus <- which(entries %/% 4096L == 3L)
  if (length(bogus)) {
    where <- at + 8 + 2 * (bogus - 1)
    image[c(where, where + 1) + 1] <- as.raw(0)
    dropped <- dropped + length(bogus)
  }
  at <- at + size
}

if (dropped) {
  writeBin(image, dll)
  message(
    "Dropped ", dropped, " base relocations of thread-local offsets from ", dll,
    " (see tools/tls-relocs.R)."
  )
}
