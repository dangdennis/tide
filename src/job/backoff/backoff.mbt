// Default backoff: min(attempt^4 + 15, 86400) seconds, then convert to ms.
// Guard: attempt^4 overflows 32-bit Int for |attempt| >= 216; beyond that
// the 86400 s cap already applies, so we short-circuit to avoid UB.

///|
pub fn seconds(
  attempt : Int32,
) -> Int32 where {
  proof_ensure: result => result >= 15,
  proof_ensure: result => result <= 86400,
} {
  let secs = if attempt >= 216 || attempt <= -216 {
    86400
  } else {
    let n = attempt * attempt * attempt * attempt + 15
    if n < 86400 {
      n
    } else {
      86400
    }
  }
  secs
}
