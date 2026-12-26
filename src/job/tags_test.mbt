// Tests for tag membership and list filtering.

///|
test "job_has_tag returns true when tag is present" {
  let job = @job.Job::new("q", "W").with_tags(["urgent", "email"])
  assert_true(@job.job_has_tag(job, "urgent"))
  assert_true(@job.job_has_tag(job, "email"))
}

///|
test "job_has_tag returns false when tag is absent" {
  let job = @job.Job::new("q", "W").with_tags(["email"])
  assert_false(@job.job_has_tag(job, "urgent"))
}

///|
test "job_has_tag returns false for empty tag list" {
  let job = @job.Job::new("q", "W")
  assert_false(@job.job_has_tag(job, "anything"))
}

///|
test "job_has_tag is case-sensitive" {
  let job = @job.Job::new("q", "W").with_tags(["Urgent"])
  assert_false(@job.job_has_tag(job, "urgent"))
}

///|
test "jobs_with_tag returns only jobs carrying the tag" {
  let j1 = @job.Job::new("q", "W").with_tags(["urgent"])
  let j2 = @job.Job::new("q", "W").with_tags(["normal"])
  let j3 = @job.Job::new("q", "W").with_tags(["urgent", "normal"])
  let filtered = @job.jobs_with_tag([j1, j2, j3], "urgent")
  assert_eq(filtered.length(), 2)
}

///|
test "jobs_with_tag returns empty array when no job matches" {
  let j1 = @job.Job::new("q", "W").with_tags(["a"])
  let j2 = @job.Job::new("q", "W").with_tags(["b"])
  let filtered = @job.jobs_with_tag([j1, j2], "c")
  assert_eq(filtered.length(), 0)
}

///|
test "jobs_with_tag on empty array returns empty array" {
  let filtered = @job.jobs_with_tag([], "x")
  assert_eq(filtered.length(), 0)
}

///|
test "jobs_with_tag does not modify the input array" {
  let jobs = [
    @job.Job::new("q", "W").with_tags(["a"]),
    @job.Job::new("q", "W").with_tags(["b"]),
  ]
  let _ = @job.jobs_with_tag(jobs, "a")
  assert_eq(jobs.length(), 2)
}
