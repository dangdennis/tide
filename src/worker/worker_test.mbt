// Unit tests for PerformResult variants and their Show/Debug output.

///|
test "PerformResult Debug: Ok" {
  debug_inspect(@worker.PerformResult::Ok, content="Ok")
}

///|
test "PerformResult Debug: Snooze" {
  debug_inspect(@worker.PerformResult::Snooze(30), content="Snooze(30)")
}

///|
test "PerformResult Debug: Discard" {
  debug_inspect(
    @worker.PerformResult::Discard("too slow"),
    content="Discard(\"too slow\")",
  )
}

///|
test "PerformResult Show: Ok" {
  inspect(@worker.PerformResult::Ok, content="Ok")
}

///|
test "PerformResult Show: Snooze embeds the delay" {
  inspect(@worker.PerformResult::Snooze(60), content="Snooze(60)")
}

///|
test "PerformResult Show: Discard quotes the reason" {
  inspect(
    @worker.PerformResult::Discard("invalid payload"),
    content="Discard(\"invalid payload\")",
  )
}
