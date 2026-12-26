// Tests for ClientConfig::from_url URL parser.

///|
test "default redis URL" {
  let config = @redis.ClientConfig::from_url("redis://127.0.0.1:6379")
  assert_eq(config.host, "127.0.0.1")
  assert_eq(config.port, 6379)
  assert_eq(config.db, 0)
  debug_inspect(config.password, content="None")
}

///|
test "URL with password, custom port, and db" {
  let config = @redis.ClientConfig::from_url("redis://:secret@myhost:1234/2")
  assert_eq(config.host, "myhost")
  assert_eq(config.port, 1234)
  assert_eq(config.db, 2)
  debug_inspect(config.password, content="Some(\"secret\")")
}

///|
test "URL with host only" {
  let config = @redis.ClientConfig::from_url("redis://myhost")
  assert_eq(config.host, "myhost")
  assert_eq(config.port, 6379)
  assert_eq(config.db, 0)
  debug_inspect(config.password, content="None")
}

///|
test "URL with host and db only" {
  let config = @redis.ClientConfig::from_url("redis://myhost/3")
  assert_eq(config.host, "myhost")
  assert_eq(config.port, 6379)
  assert_eq(config.db, 3)
  debug_inspect(config.password, content="None")
}

///|
test "URL with host and port no db" {
  let config = @redis.ClientConfig::from_url("redis://myhost:9999")
  assert_eq(config.host, "myhost")
  assert_eq(config.port, 9999)
  assert_eq(config.db, 0)
}

///|
test "URL with non-numeric db falls back to 0" {
  let config = @redis.ClientConfig::from_url("redis://myhost/notanumber")
  assert_eq(config.db, 0)
}

///|
test "invalid scheme raises ConnectionFailed" {
  let raised = try {
    let _ = @redis.ClientConfig::from_url("postgres://localhost")
    false
  } catch {
    @redis.RedisError::ConnectionFailed(_) => true
    _ => false
  }
  assert_true(raised)
}

///|
test "plain string raises ConnectionFailed" {
  let raised = try {
    let _ = @redis.ClientConfig::from_url("localhost:6379")
    false
  } catch {
    @redis.RedisError::ConnectionFailed(_) => true
    _ => false
  }
  assert_true(raised)
}
