import gleam/list
import gleeunit
import gleeunit/should
import roar

pub fn main() {
  gleeunit.main()
}

pub fn local_subscribe_test() {
  let r = roar.new(capacity: 10, scope: "test_1")
  let sub = roar.subscribe(r, "events")

  roar.publish(r, "events", 42)

  let assert Ok(42) = wait_for_message(sub.receive, 10)

  sub.cancel()
}

pub fn multiple_subscribers_test() {
  let r = roar.new(capacity: 10, scope: "test_2")
  let sub1 = roar.subscribe(r, "news")
  let sub2 = roar.subscribe(r, "news")

  roar.publish(r, "news", "breaking")

  let assert Ok("breaking") = wait_for_message(sub1.receive, 10)
  let assert Ok("breaking") = wait_for_message(sub2.receive, 10)

  sub1.cancel()
  sub2.cancel()
}

pub fn different_topics_test() {
  let r = roar.new(capacity: 10, scope: "test_3")
  let sub1 = roar.subscribe(r, "topic1")
  let sub2 = roar.subscribe(r, "topic2")

  roar.publish(r, "topic1", 1)
  roar.publish(r, "topic2", 2)

  let assert Ok(1) = wait_for_message(sub1.receive, 10)
  let assert Ok(2) = wait_for_message(sub2.receive, 10)

  // topic1 subscriber shouldn't see topic2 messages
  let assert Error(Nil) = wait_for_message(sub1.receive, 10)

  sub1.cancel()
  sub2.cancel()
}

pub fn callback_test() {
  let r = roar.new(capacity: 10, scope: "test_4")
  let cancel = roar.on(r, "test", fn(msg) { should.equal(msg, "hello") })

  roar.publish(r, "test", "hello")

  let _ = list.range(0, 200)

  cancel()
}

pub fn different_scopes_isolated_test() {
  let r1 = roar.new(capacity: 10, scope: "scope_a")
  let r2 = roar.new(capacity: 10, scope: "scope_b")

  let sub1 = roar.subscribe(r1, "events")
  let sub2 = roar.subscribe(r2, "events")

  roar.publish(r1, "events", "message1")
  roar.publish(r2, "events", "message2")

  let assert Ok("message1") = wait_for_message(sub1.receive, 10)
  let assert Ok("message2") = wait_for_message(sub2.receive, 10)

  sub1.cancel()
  sub2.cancel()
}

pub fn no_duplicate_delivery_test() {
  let r = roar.new(capacity: 10, scope: "test_dupes")
  let sub = roar.subscribe(r, "test")

  roar.publish(r, "test", 1)
  roar.publish(r, "test", 2)
  roar.publish(r, "test", 3)

  // Should receive exactly 3 messages (not 6 if duplicated)
  let assert Ok(1) = wait_for_message(sub.receive, 10)
  let assert Ok(2) = wait_for_message(sub.receive, 10)
  let assert Ok(3) = wait_for_message(sub.receive, 10)

  let assert Error(Nil) = wait_for_message(sub.receive, 10)

  sub.cancel()
}

fn wait_for_message(
  receive_fn: fn() -> Result(a, Nil),
  max_attempts: Int,
) -> Result(a, Nil) {
  case receive_fn() {
    Ok(msg) -> Ok(msg)
    Error(Nil) if max_attempts > 0 -> {
      let _ = list.range(0, 200)
      wait_for_message(receive_fn, max_attempts - 1)
    }
    Error(Nil) -> Error(Nil)
  }
}
