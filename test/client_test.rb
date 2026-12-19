# frozen_string_literal: true

require_relative "test_helper"
require "delegate"

class ClientTest < Minitest::Test
  TABLE = "locks"

  def setup
    MotoServer.reset
    @ddb = MotoServer.client
    @typed = MotoServer.client(simple_attributes: false)
    @made = []
  end

  def teardown
    @made.each(&:close)
  end

  def table!
    DynamoDBLock::Client.create_lock_table(@ddb, TABLE, wait: true)
  end

  def client(owner, dynamodb: @ddb, **options)
    options = { lease_duration: 1.0, heartbeat_period: 0.2 }.merge(options)
    DynamoDBLock::Client.new(dynamodb, TABLE, owner_name: owner, **options).tap { |c| @made << c }
  end

  # The raw item, as typed attribute values.
  def item(key, table = TABLE)
    @typed.get_item(table_name: table, key: { "key" => { s: key } }).item
  end

  def monotonic = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def test_table_helpers
    c = DynamoDBLock::Client.new(@ddb, TABLE, create_heartbeat_background_thread: false)
    refute c.lock_table_exists?
    assert_raises(DynamoDBLock::LockTableDoesNotExistError) { c.assert_lock_table_exists }
    DynamoDBLock::Client.create_lock_table(@ddb, TABLE, read_capacity: 1, write_capacity: 1)
    assert c.lock_table_exists?
    c.assert_lock_table_exists
    schema = @ddb.describe_table(table_name: TABLE).table.key_schema.map(&:to_h)
    assert_equal [{ attribute_name: "key", key_type: "HASH" }], schema
    assert_raises(ArgumentError) { DynamoDBLock::Client.create_lock_table(@ddb, "x", read_capacity: 1) }
  end

  def test_item_layout_matches_the_java_client
    table!
    lock = client("owner-a").acquire_lock("job", data: "\x00\x01".b, additional_attributes: { "extra" => 7 })
    stored = item("job").transform_values { |v| v.to_h.compact }
    expected = {
      "key" => { s: "job" }, "ownerName" => { s: "owner-a" }, "leaseDuration" => { s: "1000" },
      "recordVersionNumber" => { s: lock.record_version_number }, "data" => { b: "\x00\x01".b }, "extra" => { n: "7" }
    }
    assert_equal expected, stored
  end

  def test_acquire_release_and_reacquire
    table!
    a = client("a")
    b = client("b")
    lock = a.acquire_lock("job")
    assert a.lock?("job")
    refute b.lock?("job")
    assert_nil b.try_acquire_lock("job", additional_time_to_wait_for_lock: 0.1, refresh_period: 0.05)
    assert a.release_lock(lock)
    assert lock.released?
    assert lock.expired?
    assert_nil item("job") # deleted on release by default
    assert_equal "b", b.acquire_lock("job").owner_name
  end

  def test_block_form_releases_the_lock
    table!
    a = client("a")
    result = a.acquire_lock("job") do |lock|
      assert a.lock?("job")
      assert_kind_of DynamoDBLock::LockItem, lock
      :done
    end
    assert_equal :done, result
    refute a.lock?("job")
    assert_nil item("job")
    assert_raises(RuntimeError) { a.acquire_lock("job") { raise "boom" } }
    assert_nil item("job"), "released even when the block raises"
  end

  def test_lock_is_kept_by_heartbeats
    table!
    a = client("a", lease_duration: 0.6, heartbeat_period: 0.1)
    b = client("b", lease_duration: 0.6, heartbeat_period: 0.1)
    a.acquire_lock("job")
    start = monotonic
    assert_raises(DynamoDBLock::LockNotGrantedError) do
      b.acquire_lock("job", additional_time_to_wait_for_lock: 0.6, refresh_period: 0.05)
    end
    assert_operator monotonic - start, :>=, 1.1
    assert a.lock?("job")
  end

  def test_expired_lock_is_taken_over
    table!
    crashed = client("crashed", lease_duration: 0.4, heartbeat_period: 0.1, create_heartbeat_background_thread: false)
    b = client("b")
    old = crashed.acquire_lock("job")
    start = monotonic
    lock = b.acquire_lock("job", refresh_period: 0.05)
    assert_equal "b", lock.owner_name
    assert_operator monotonic - start, :>=, 0.4
    assert_raises(DynamoDBLock::LockNotGrantedError) { crashed.send_heartbeat(old) }
    refute crashed.release_lock(old)
    assert b.lock?("job")
  end

  def test_release_by_someone_else_is_refused
    table!
    a = client("a")
    lock = a.acquire_lock("job")
    refute client("b").release_lock(lock)
    assert a.lock?("job")
  end

  def test_released_lock_keeps_data
    table!
    a = client("a")
    b = client("b")
    lock = a.acquire_lock("job", data: "v1", delete_lock_on_release: false)
    assert a.release_lock(lock, data: "v2")
    assert_equal "1", item("job")["isReleased"].s
    assert_nil a.get_lock("job")
    lock_b = b.acquire_lock("job", replace_data: false, delete_lock_on_release: false)
    assert_equal "v2", lock_b.data
    refute item("job").key?("isReleased")
  end

  def test_acquire_released_locks_consistently
    table!
    a = client("a")
    a.release_lock(a.acquire_lock("job", delete_lock_on_release: false))
    assert_equal "b", client("b").acquire_lock("job", acquire_released_locks_consistently: true).owner_name
  end

  def test_update_existing_lock_record_keeps_other_attributes
    table!
    a = client("a")
    b = client("b")
    a.release_lock(a.acquire_lock("job", delete_lock_on_release: false))
    @ddb.update_item(table_name: TABLE, key: { "key" => "job" }, update_expression: "SET mine = :m",
                     expression_attribute_values: { ":m" => "keep me" })
    b.acquire_lock("job", update_existing_lock_record: true)
    stored = item("job")
    assert_equal "keep me", stored["mine"].s
    assert_equal "b", stored["ownerName"].s
    refute stored.key?("isReleased")
    b.acquire_lock("new", update_existing_lock_record: true)
    assert_equal "b", item("new")["ownerName"].s
  end

  def test_acquire_only_if_lock_already_exists
    table!
    assert_raises(DynamoDBLock::LockNotGrantedError) do
      client("a").acquire_lock("missing", acquire_only_if_lock_already_exists: true, additional_time_to_wait_for_lock: 0)
    end
  end

  def test_skip_blocking_wait
    table!
    a = client("a", lease_duration: 0.4, heartbeat_period: 0.1, create_heartbeat_background_thread: false)
    b = client("b")
    a.acquire_lock("job")
    assert_raises(DynamoDBLock::LockCurrentlyUnavailableError) { b.acquire_lock("job", skip_blocking_wait: true) }
    sleep 0.5
    # b saw the same version a lease ago, so it knows the lock expired.
    assert_equal "b", b.acquire_lock("job", skip_blocking_wait: true).owner_name
  end

  def test_reentrant
    table!
    a = client("a")
    lock = a.acquire_lock("job")
    assert_same lock, a.acquire_lock("job", reentrant: true)
    assert_raises(DynamoDBLock::LockNotGrantedError) do
      a.acquire_lock("job", additional_time_to_wait_for_lock: 0, refresh_period: 0.05)
    end
  end

  def test_send_heartbeat_with_data_and_lease
    table!
    a = client("a", create_heartbeat_background_thread: false)
    lock = a.acquire_lock("job", data: "x")
    rvn = lock.record_version_number
    a.send_heartbeat(lock, data: "y", lease_duration_to_ensure: 5)
    refute_equal rvn, lock.record_version_number
    assert_equal "y", lock.data
    assert_in_delta 5.0, lock.lease_duration
    assert_equal "5000", item("job")["leaseDuration"].s
    a.send_heartbeat(lock, delete_data: true)
    assert_nil lock.data
    refute item("job").key?("data")
    assert_raises(ArgumentError) { a.send_heartbeat(lock, data: "z", delete_data: true) }
    lock.ensure(0.1) # plenty of lease left: no heartbeat
    a.release_lock(lock)
    assert_raises(DynamoDBLock::LockNotGrantedError) { a.send_heartbeat(lock) }
    assert_raises(DynamoDBLock::LockNotGrantedError) { lock.ensure(1) }
  end

  # Fails the next update_item with HTTP 503, as DynamoDB does when it is unavailable.
  class FlakyDynamoDB < SimpleDelegator
    attr_accessor :fail_next_update

    def update_item(*args, **kw)
      if fail_next_update
        self.fail_next_update = false
        context = Seahorse::Client::RequestContext.new
        context.http_response.status_code = 503
        raise Aws::DynamoDB::Errors::ServiceUnavailable.new(context, "Service unavailable")
      end
      __getobj__.update_item(*args, **kw)
    end
  end

  def test_hold_lock_on_service_unavailable
    table!
    flaky = FlakyDynamoDB.new(@ddb)
    a = client("a", dynamodb: flaky, create_heartbeat_background_thread: false, hold_lock_on_service_unavailable: true)
    lock = a.acquire_lock("job")
    before = lock.lookup_time_ms
    sleep 0.01
    flaky.fail_next_update = true
    a.send_heartbeat(lock)
    assert_operator lock.lookup_time_ms, :>, before
    assert a.lock?("job")

    b = client("b", dynamodb: flaky, create_heartbeat_background_thread: false)
    lock_b = b.acquire_lock("other")
    flaky.fail_next_update = true
    assert_raises(Aws::DynamoDB::Errors::ServiceError) { b.send_heartbeat(lock_b) }
  end

  def test_typed_attribute_values_client
    table!
    typed = client("typed", dynamodb: @typed)
    plain = client("plain")
    lock = typed.acquire_lock("job", data: "bytes", additional_attributes: { "extra" => { s: "v" } })
    seen = plain.get_lock("job")
    assert_equal "typed", seen.owner_name
    assert_equal "bytes", seen.data
    assert_equal "v", seen.additional_attributes["extra"]
    assert_equal "bytes", typed.get_lock_from_dynamodb("job").data
    assert typed.release_lock(lock)
  end

  def test_sort_key_tables
    DynamoDBLock::Client.create_lock_table(@ddb, "sk", partition_key_name: "pk", sort_key_name: "sk")
    options = { partition_key_name: "pk", sort_key_name: "sk", lease_duration: 1, heartbeat_period: 0.2 }
    a = DynamoDBLock::Client.new(@ddb, "sk", owner_name: "a", **options).tap { |c| @made << c }
    b = DynamoDBLock::Client.new(@ddb, "sk", owner_name: "b", **options).tap { |c| @made << c }
    l1 = a.acquire_lock("tenant", sort_key: "r1")
    a.acquire_lock("tenant", sort_key: "r2", data: "d")
    assert_nil b.try_acquire_lock("tenant", sort_key: "r1", additional_time_to_wait_for_lock: 0)
    assert_equal "b", b.acquire_lock("tenant", sort_key: "r3").owner_name
    owners = a.get_locks_by_partition_key("tenant").to_h { |lk| [lk.sort_key, lk.owner_name] }
    assert_equal({ "r1" => "a", "r2" => "a", "r3" => "b" }, owners)
    assert a.release_lock(l1)
    assert_equal "b", b.acquire_lock("tenant", sort_key: "r1").owner_name
    assert_raises(ArgumentError) { a.acquire_lock("tenant") }
  end

  def test_get_all_locks_pages_through_the_table
    table!
    a = client("a", create_heartbeat_background_thread: false, lease_duration: 60)
    30.times { |i| a.acquire_lock("k#{i}", data: "x" * 50_000) } # big items force several scan pages
    assert_equal 30.times.map { |i| "k#{i}" }.sort, a.get_all_locks_from_dynamodb.map(&:partition_key).sort
  end

  # Queue#pop(timeout:) only exists from Ruby 3.2, and the gem supports 3.0.
  def pop_within(queue, seconds)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds
    loop do
      return queue.pop(true) unless queue.empty?
      return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep 0.01
    end
  end

  def test_session_monitor
    table!
    fired = Queue.new
    a = client("a", lease_duration: 1.0, heartbeat_period: 0.1, create_heartbeat_background_thread: false)
    lock = a.acquire_lock("job", safe_time_without_heartbeat: 0.3, session_monitor_callback: -> { fired << true })
    refute lock.about_to_expire?
    assert pop_within(fired, 2)
    assert lock.about_to_expire?
    assert_raises(ArgumentError) { a.acquire_lock("x", safe_time_without_heartbeat: 0.05, session_monitor_callback: -> {}) }
    assert_raises(ArgumentError) { a.acquire_lock("x", safe_time_without_heartbeat: 2, session_monitor_callback: -> {}) }
    plain = a.acquire_lock("plain")
    assert_raises(DynamoDBLock::SessionMonitorNotSetError) { plain.about_to_expire? }
  end

  def test_session_monitor_stops_on_release
    table!
    fired = Queue.new
    a = client("a", lease_duration: 1.0, heartbeat_period: 0.1, create_heartbeat_background_thread: false)
    lock = a.acquire_lock("job", safe_time_without_heartbeat: 0.3, session_monitor_callback: -> { fired << true })
    a.release_lock(lock)
    assert_nil pop_within(fired, 0.5)
  end

  def test_close_releases_held_locks
    table!
    c = DynamoDBLock::Client.new(@ddb, TABLE, owner_name: "a", lease_duration: 1, heartbeat_period: 0.2)
    c.acquire_lock("left-open")
    c.close
    assert_nil item("left-open")
  end

  def test_invalid_arguments
    table!
    assert_raises(ArgumentError) { DynamoDBLock::Client.new(@ddb, TABLE, lease_duration: 1, heartbeat_period: 0.6) }
    c = client("a", create_heartbeat_background_thread: false)
    assert_raises(ArgumentError) { c.acquire_lock("job", additional_attributes: { "ownerName" => "me" }) }
    assert_raises(ArgumentError) { c.acquire_lock("job", sort_key: "x") }
    refute_empty DynamoDBLock::Client.new(@ddb, TABLE, create_heartbeat_background_thread: false).owner_name
  end

  def test_many_threads_one_winner
    table!
    owners = 8.times.map { |i| client("c#{i}") }
    winners = Queue.new
    owners.map do |c|
      Thread.new do
        got = c.try_acquire_lock("race", additional_time_to_wait_for_lock: 0, refresh_period: 0.05)
        winners << c.owner_name if got
      end
    end.each(&:join)
    assert_equal 1, winners.size
  end
end
