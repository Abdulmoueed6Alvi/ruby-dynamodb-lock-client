# frozen_string_literal: true

# Ruby and AWS's Java lock client share locks in the same table.
#
# These tests run test/java/LockTool.java (built around
# com.amazonaws:dynamodb-lock-client 1.3.0) against the moto server. They need
# Java and Maven, and are skipped otherwise; set DYNAMODB_LOCK_REQUIRE_JAVA=1 to
# make a missing setup a failure (CI does). The first run downloads the Java
# dependencies with Maven.

require_relative "test_helper"
require "json"
require "open3"
require "base64"

class JavaInteropTest < Minitest::Test
  JAVA_DIR = File.expand_path("java", __dir__)
  LEASE_MS = 2000
  HEARTBEAT_MS = 500

  def self.tool?(name)
    system(name, "-version", out: File::NULL, err: File::NULL)
  end
  HAVE_JAVA = tool?("java") && tool?("javac") && system("mvn", "-v", out: File::NULL, err: File::NULL)

  def self.classpath
    @classpath ||= begin
      classpath_file = File.join(JAVA_DIR, "classpath.txt")
      build = File.join(JAVA_DIR, "build")
      unless File.exist?(classpath_file)
        system("mvn", "-q", "-B", "dependency:build-classpath", "-Dmdep.outputFile=classpath.txt",
               chdir: JAVA_DIR, exception: true)
      end
      classpath = File.read(classpath_file).strip
      unless File.exist?(File.join(build, "LockTool.class"))
        system("javac", "-d", build, "-cp", classpath, File.join(JAVA_DIR, "src/main/java/LockTool.java"),
               exception: true)
      end
      "#{classpath}#{File::PATH_SEPARATOR}#{build}"
    end
  end

  # The Java lock tool: one JSON line out for every command line in.
  class JavaClient
    def initialize(owner)
      @stdin, @stdout, @wait = Open3.popen2("java", "-cp", JavaInteropTest.classpath, "LockTool",
                                            MotoServer.endpoint, "locks", owner, LEASE_MS.to_s, HEARTBEAT_MS.to_s,
                                            err: File::NULL)
    end

    def call(command)
      @stdin.puts(command)
      @stdin.flush
      line = @stdout.gets
      raise "the Java lock tool exited" if line.nil?

      JSON.parse(line)
    end

    def kill
      Process.kill("KILL", @wait.pid)
      @wait.join
    end

    def close
      return unless @wait.alive?

      call("quit")
      @wait.join(30)
    end
  end

  def setup
    unless HAVE_JAVA
      raise "Java, javac and Maven are required for the Java interop tests" if ENV["DYNAMODB_LOCK_REQUIRE_JAVA"]

      skip "Java, javac or Maven is not installed"
    end
    MotoServer.reset
    @ddb = MotoServer.client
    @typed = MotoServer.client(simple_attributes: false)
    DynamoDBLock::Client.create_lock_table(@ddb, "locks")
    @closers = []
  end

  def teardown
    @closers.reverse_each(&:close)
  end

  def java(owner = "java-owner")
    JavaClient.new(owner).tap { |c| @closers << c }
  end

  def ruby_client(**options)
    DynamoDBLock::Client.new(@ddb, "locks", owner_name: "ruby-owner", lease_duration: LEASE_MS / 1000.0,
                                            heartbeat_period: HEARTBEAT_MS / 1000.0, **options).tap { |c| @closers << c }
  end

  def monotonic = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def test_java_lock_blocks_ruby_until_released
    j = java
    rb = ruby_client
    assert j.call("acquire job 0 from-java")["ok"]
    start = monotonic
    assert_nil rb.try_acquire_lock("job", additional_time_to_wait_for_lock: 0.5, refresh_period: 0.1)
    # Ruby watched the lock for a full lease while Java heartbeated it.
    assert_operator monotonic - start, :>=, LEASE_MS / 1000.0
    seen = rb.get_lock("job")
    assert_equal "java-owner", seen.owner_name
    assert_equal "from-java", seen.data
    assert j.call("release job")["ok"]
    assert_equal "ruby-owner", rb.acquire_lock("job", additional_time_to_wait_for_lock: 0).owner_name
  end

  def test_ruby_lock_blocks_java_until_released
    j = java
    rb = ruby_client
    lock = rb.acquire_lock("job", data: "from-ruby")
    got = j.call("get job")
    assert got["present"]
    assert_equal "ruby-owner", got["owner"]
    assert_equal Base64.strict_encode64("from-ruby"), got["data"]
    start = monotonic
    refute j.call("acquire job 500")["ok"]
    assert_operator monotonic - start, :>=, LEASE_MS / 1000.0 # Ruby's heartbeats kept it
    assert rb.release_lock(lock)
    assert j.call("acquire job 0")["ok"]
    refute rb.lock?("job")
  end

  def test_java_takes_over_from_a_crashed_ruby_owner
    j = java
    crashed = ruby_client(create_heartbeat_background_thread: false)
    crashed.acquire_lock("job") # never heartbeated or released
    start = monotonic
    assert j.call("acquire job #{LEASE_MS}")["ok"]
    assert_operator monotonic - start, :>=, LEASE_MS / 1000.0
    refute crashed.release_lock(crashed.get_lock("job"))
  end

  def test_ruby_takes_over_from_a_crashed_java_owner
    doomed = JavaClient.new("doomed-java")
    assert doomed.call("acquire job 0")["ok"]
    doomed.kill
    rb = ruby_client
    start = monotonic
    lock = rb.acquire_lock("job", refresh_period: 0.1)
    assert_equal "ruby-owner", lock.owner_name
    assert_operator monotonic - start, :>=, LEASE_MS / 1000.0
  end

  def test_same_item_layout
    j = java
    assert j.call("acquire j 0 x")["ok"]
    rb = ruby_client
    rb.acquire_lock("p", data: "x")
    java_item = @typed.get_item(table_name: "locks", key: { "key" => { s: "j" } }).item
    ruby_item = @typed.get_item(table_name: "locks", key: { "key" => { s: "p" } }).item
    shape = ->(item) { item.transform_values { |v| v.to_h.compact.keys }.sort.to_h }
    assert_equal shape.call(java_item), shape.call(ruby_item)
  end
end
