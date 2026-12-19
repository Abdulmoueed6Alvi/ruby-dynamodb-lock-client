# frozen_string_literal: true

require "logger"
require "monitor"
require "securerandom"
require "socket"
require "stringio"

module DynamoDBLock
  # Distributed locks stored in a DynamoDB table.
  #
  # The table layout, attribute names and locking protocol are those of AWS's
  # Java lock client (com.amazonaws:dynamodb-lock-client), so Ruby, Java,
  # Python (pydynamolock) and Node.js (dynamolock) processes can lock the same
  # items in the same table.
  class Client
    # Attribute names, the same as the Java client's, so both can share a table.
    DATA = "data"
    OWNER_NAME = "ownerName"
    LEASE_DURATION = "leaseDuration"
    RECORD_VERSION_NUMBER = "recordVersionNumber"
    IS_RELEASED = "isReleased"
    IS_RELEASED_VALUE = "1"

    PK = "#pk"
    SK = "#sk"
    RVN = "#rvn"
    ON = "#on"
    LD = "#ld"
    D = "#d"
    IR = "#ir"

    ACQUIRE_NEW_PK = "attribute_not_exists(#{PK})"
    ACQUIRE_NEW_PK_SK = "attribute_not_exists(#{PK}) AND attribute_not_exists(#{SK})"
    PK_EXISTS_AND_IS_RELEASED = "attribute_exists(#{PK}) AND #{IR} = :ir"
    PK_SK_EXISTS_AND_IS_RELEASED = "attribute_exists(#{PK}) AND attribute_exists(#{SK}) AND #{IR} = :ir"
    PK_SK_EXISTS_RVN_SAME_AND_IS_RELEASED =
      "attribute_exists(#{PK}) AND attribute_exists(#{SK}) AND #{RVN} = :rvn AND #{IR} = :ir"
    PK_SK_EXISTS_RVN_SAME = "attribute_exists(#{PK}) AND attribute_exists(#{SK}) AND #{RVN} = :rvn"
    PK_SK_EXISTS_OWNER_SAME_RVN_SAME = "#{PK_SK_EXISTS_RVN_SAME} AND #{ON} = :on "
    PK_EXISTS_RVN_SAME_AND_IS_RELEASED = "(attribute_exists(#{PK}) AND #{RVN} = :rvn AND #{IR} = :ir)"
    PK_EXISTS_RVN_SAME = "attribute_exists(#{PK}) AND #{RVN} = :rvn"
    PK_EXISTS_OWNER_SAME_RVN_SAME = "#{PK_EXISTS_RVN_SAME} AND #{ON} = :on"
    UPDATE_IS_RELEASED = "SET #{IR} = :ir"
    UPDATE_IS_RELEASED_AND_DATA = "#{UPDATE_IS_RELEASED}, #{D} = :d"
    UPDATE_LEASE_AND_RVN = "SET #{LD} = :ld, #{RVN} = :newRvn"
    UPDATE_LEASE_AND_RVN_REMOVE_DATA = "#{UPDATE_LEASE_AND_RVN} REMOVE #{D}"
    UPDATE_LEASE_AND_RVN_AND_DATA = "#{UPDATE_LEASE_AND_RVN}, #{D} = :d"
    REMOVE_IS_RELEASED = " REMOVE #{IR} "

    DEFAULT_BUFFER_MS = 1000

    attr_reader :dynamodb, :table_name, :partition_key_name, :sort_key_name, :owner_name, :lease_duration_ms,
                :heartbeat_period_ms, :hold_lock_on_service_unavailable, :max_lock_observation_cache_size
    attr_accessor :logger

    # Create a lock table with string keys. Uses on-demand billing unless
    # read_capacity and write_capacity are given. With wait: true, returns once
    # the table is active.
    def self.create_lock_table(dynamodb, table_name, partition_key_name: "key", sort_key_name: nil,
                               read_capacity: nil, write_capacity: nil, wait: false)
      key_schema = [{ attribute_name: partition_key_name, key_type: "HASH" }]
      definitions = [{ attribute_name: partition_key_name, attribute_type: "S" }]
      if sort_key_name
        key_schema << { attribute_name: sort_key_name, key_type: "RANGE" }
        definitions << { attribute_name: sort_key_name, attribute_type: "S" }
      end
      request = { table_name: table_name, key_schema: key_schema, attribute_definitions: definitions }
      if read_capacity || write_capacity
        raise ArgumentError, "give both read_capacity and write_capacity, or neither" unless read_capacity && write_capacity

        request[:provisioned_throughput] = { read_capacity_units: read_capacity, write_capacity_units: write_capacity }
      else
        request[:billing_mode] = "PAY_PER_REQUEST"
      end
      response = dynamodb.create_table(request)
      dynamodb.wait_until(:table_exists, table_name: table_name) if wait
      response
    end

    # @param dynamodb [Aws::DynamoDB::Client] the DynamoDB client
    # @param table_name [String] the lock table
    # @param partition_key_name [String] name of the table's partition key (default "key")
    # @param sort_key_name [String, nil] name of the sort key, if the table has one
    # @param owner_name [String, nil] identifies this client in the table (default: host name + UUID)
    # @param lease_duration [Numeric] seconds a lock stays held without a heartbeat (default 20)
    # @param heartbeat_period [Numeric] seconds between heartbeats of the background thread (default 5)
    # @param create_heartbeat_background_thread [Boolean] heartbeat every held lock in a thread
    #   (default true); without it, call #send_heartbeat
    # @param hold_lock_on_service_unavailable [Boolean] keep locks when a heartbeat fails with HTTP 503
    # @param max_lock_observation_cache_size [Integer] locks of other owners remembered for skip_blocking_wait
    # @param logger [Logger, nil] where warnings go (default: a Logger on $stderr at WARN)
    def initialize(dynamodb, table_name, partition_key_name: "key", sort_key_name: nil, owner_name: nil,
                   lease_duration: 20, heartbeat_period: 5, create_heartbeat_background_thread: true,
                   hold_lock_on_service_unavailable: false, max_lock_observation_cache_size: 10_000, logger: nil)
      raise ArgumentError, "DynamoDB client object cannot be nil" if dynamodb.nil?
      raise ArgumentError, "Table name cannot be empty" if table_name.nil? || table_name.empty?

      @dynamodb = dynamodb
      @table_name = table_name
      @partition_key_name = partition_key_name
      @sort_key_name = sort_key_name
      @owner_name = owner_name || "#{Socket.gethostname}#{SecureRandom.uuid}"
      @lease_duration_ms = Clock.ms(lease_duration)
      @heartbeat_period_ms = Clock.ms(heartbeat_period)
      @hold_lock_on_service_unavailable = hold_lock_on_service_unavailable
      @max_lock_observation_cache_size = max_lock_observation_cache_size
      @logger = logger || Logger.new($stderr, level: Logger::WARN, progname: "dynamodb_lock")
      @simple = !dynamodb.respond_to?(:config) || !dynamodb.config.respond_to?(:simple_attributes) ||
                dynamodb.config.simple_attributes
      @locks = {}
      @not_my_locks = {}
      @session_monitors = {}
      @state = Monitor.new
      @shutting_down = StopSignal.new
      @background = nil
      return unless create_heartbeat_background_thread

      if @lease_duration_ms < 2 * @heartbeat_period_ms
        raise ArgumentError, "Heartbeat period must be no more than half the length of the lease duration, or " \
                             "locks might expire due to the heartbeat thread taking too long to update them " \
                             "(4+ times shorter is better)"
      end
      @background = Thread.new { run_heartbeats }
      @background.name = "dynamodb-lock-heartbeat" if @background.respond_to?(:name=)
    end

    def inspect
      "#<DynamoDBLock::Client table=#{@table_name.inspect} owner=#{@owner_name.inspect}>"
    end

    # -- the table -------------------------------------------------------------

    # True if the lock table exists and is ACTIVE or UPDATING.
    def lock_table_exists?
      status = @dynamodb.describe_table(table_name: @table_name).table.table_status
      %w[ACTIVE UPDATING].include?(status)
    rescue Aws::DynamoDB::Errors::ResourceNotFoundException
      false
    end

    # Raise LockTableDoesNotExistError unless the lock table exists.
    def assert_lock_table_exists
      exists = begin
        lock_table_exists?
      rescue StandardError => e
        raise LockTableDoesNotExistError, "Lock table #{@table_name} does not exist (#{e.message})"
      end
      raise LockTableDoesNotExistError, "Lock table #{@table_name} does not exist" unless exists
    end

    # -- acquiring ---------------------------------------------------------------

    # Acquire a lock, waiting for it if someone else holds it.
    #
    # If the lock is held, the client watches it: when its record version
    # number has not changed for a whole lease duration, the owner is
    # considered gone and the lock is taken over. The call gives up (raising
    # LockNotGrantedError) after that lease duration plus
    # additional_time_to_wait_for_lock (default 1 second).
    #
    # With a block, yields the lock and releases it when the block ends, and
    # returns the block's value.
    #
    # @param partition_key [String] the lock's name (partition key value)
    # @param sort_key [String, nil] sort key value, required when the table has a sort key
    # @param data [String, nil] bytes to store with the lock
    # @param replace_data [Boolean] write data even if the lock already had data (default true)
    # @param delete_lock_on_release [Boolean] delete the item on release instead of marking it released
    # @param acquire_only_if_lock_already_exists [Boolean] fail if there is no item for this lock
    # @param refresh_period [Numeric, nil] seconds between checks while waiting (default 1)
    # @param additional_time_to_wait_for_lock [Numeric, nil] extra seconds to wait (default 1)
    # @param additional_attributes [Hash] extra attributes to store, in the form your DynamoDB client takes
    # @param update_existing_lock_record [Boolean] update the item instead of replacing it
    # @param acquire_released_locks_consistently [Boolean] only take a released lock if its record version
    #   number has not changed since it was read
    # @param skip_blocking_wait [Boolean] raise LockCurrentlyUnavailableError at once if someone holds the lock
    # @param reentrant [Boolean] return the lock this client already holds instead of failing
    # @param safe_time_without_heartbeat [Numeric, nil] with session_monitor_callback, seconds after the last
    #   heartbeat when the lock is considered about to expire
    # @param session_monitor_callback [Proc, nil] called in a new thread when that time passes
    def acquire_lock(partition_key, sort_key: nil, data: nil, replace_data: true, delete_lock_on_release: true,
                     acquire_only_if_lock_already_exists: false, refresh_period: nil,
                     additional_time_to_wait_for_lock: nil, additional_attributes: {},
                     update_existing_lock_record: false, acquire_released_locks_consistently: false,
                     skip_blocking_wait: false, reentrant: false, safe_time_without_heartbeat: nil,
                     session_monitor_callback: nil, &block)
      lock = acquire(partition_key, sort_key, data, replace_data, delete_lock_on_release,
                     acquire_only_if_lock_already_exists, refresh_period, additional_time_to_wait_for_lock,
                     additional_attributes, update_existing_lock_record, acquire_released_locks_consistently,
                     skip_blocking_wait, reentrant, safe_time_without_heartbeat, session_monitor_callback)
      return lock unless block

      begin
        yield lock
      ensure
        release_lock(lock)
      end
    end

    # Like #acquire_lock, but returns nil instead of raising when the lock is not granted.
    def try_acquire_lock(partition_key, **options, &block)
      acquire_lock(partition_key, **options, &block)
    rescue LockNotGrantedError
      nil
    end

    # True if this client holds that lock and it has not expired.
    def lock?(partition_key, sort_key = nil)
      lock = @state.synchronize { @locks[Clock.unique_identifier(partition_key, sort_key)] }
      !lock.nil? && !lock.expired?
    end
    alias has_lock? lock?

    # -- releasing ------------------------------------------------------------------

    # Release a lock this client holds.
    #
    # @param delete_lock [Boolean, nil] delete the item (default: the lock's delete_lock_on_release),
    #   or only mark it released, keeping its data
    # @param best_effort [Boolean] clean up locally even if DynamoDB cannot be reached
    # @param data [String, nil] new data to leave in the item when it is not deleted
    # @return [Boolean] false if the lock is not this client's or someone else took it in the meantime
    def release_lock(lock, delete_lock: nil, best_effort: false, data: nil)
      raise ArgumentError, "Cannot release nil lock" if lock.nil?
      return false if lock.owner_name != @owner_name

      delete = delete_lock.nil? ? lock.delete_lock_on_release : delete_lock
      lock.mutex.synchronize do
        begin
          @state.synchronize { @locks.delete(lock.unique_identifier) }
          values = { ":rvn" => s(lock.record_version_number), ":on" => s(lock.owner_name) }
          names = { PK => @partition_key_name, ON => OWNER_NAME, RVN => RECORD_VERSION_NUMBER }
          condition = if @sort_key_name
                        names[SK] = @sort_key_name
                        PK_SK_EXISTS_OWNER_SAME_RVN_SAME
                      else
                        PK_EXISTS_OWNER_SAME_RVN_SAME
                      end
          key = keys(lock.partition_key, lock.sort_key)
          if delete
            @dynamodb.delete_item(table_name: @table_name, key: key, condition_expression: condition,
                                  expression_attribute_names: names, expression_attribute_values: values)
          else
            names[IR] = IS_RELEASED
            values[":ir"] = s(IS_RELEASED_VALUE)
            expression = UPDATE_IS_RELEASED
            unless data.nil?
              expression = UPDATE_IS_RELEASED_AND_DATA
              names[D] = DATA
              values[":d"] = b(data)
            end
            @dynamodb.update_item(table_name: @table_name, key: key, update_expression: expression,
                                  condition_expression: condition, expression_attribute_names: names,
                                  expression_attribute_values: values)
          end
        rescue Aws::DynamoDB::Errors::ConditionalCheckFailedException
          @logger.debug("Someone else acquired the lock before it was released")
          return false
        rescue Aws::Errors::ServiceError, Seahorse::Client::NetworkingError => e
          raise unless best_effort

          @logger.warn("Ignoring an error and continuing to clean up: #{e.message}")
        end
        lock.mark_released
        remove_session_monitor(lock.unique_identifier)
      end
      true
    end

    # Release every lock this client holds.
    def release_all_locks
      held = @state.synchronize { @locks.values }
      held.each do |lock|
        release_lock(lock)
      rescue StandardError => e
        @logger.warn("Failed to release lock #{lock.unique_identifier}, continuing: #{e.message}")
      end
    end

    # -- reading ----------------------------------------------------------------------

    # The lock if this client holds it, else what the table says (nil if free or released).
    #
    # A lock read from the table that someone else holds is returned with an
    # empty record version number and zero lookup time, as the Java client
    # does, so it reads as expired.
    def get_lock(partition_key, sort_key = nil)
      check_sort_key(sort_key)
      local = @state.synchronize { @locks[Clock.unique_identifier(partition_key, sort_key)] }
      return local if local

      lock = get_lock_from_dynamodb(partition_key, sort_key)
      return nil if lock.nil? || lock.released?

      lock.update_record_version_number("", 0, lock.lease_duration_ms)
      lock
    end

    # Read the lock item from the table (consistent read), or nil if there is none.
    def get_lock_from_dynamodb(partition_key, sort_key = nil, delete_lock_on_release: false)
      check_sort_key(sort_key)
      item = @dynamodb.get_item(table_name: @table_name, key: keys(partition_key, sort_key), consistent_read: true).item
      return nil if item.nil? || item.empty?

      lock_from_item(partition_key, sort_key, delete_lock_on_release, item)
    end

    # Every lock item in the table (a scan; pages are fetched as you iterate).
    # Returns an Enumerator without a block.
    def get_all_locks_from_dynamodb(delete_on_release: false)
      return enum_for(:get_all_locks_from_dynamodb, delete_on_release: delete_on_release) unless block_given?

      request = { table_name: @table_name }
      loop do
        page = @dynamodb.scan(request)
        page.items.each do |item|
          yield lock_from_scanned(read_s(item[@partition_key_name]), delete_on_release, item)
        end
        break if page.last_evaluated_key.nil? || page.last_evaluated_key.empty?

        request[:exclusive_start_key] = page.last_evaluated_key
      end
    end

    # Every lock item with this partition key (useful with a sort key).
    # Returns an Enumerator without a block.
    def get_locks_by_partition_key(partition_key, delete_on_release: false)
      unless block_given?
        return enum_for(:get_locks_by_partition_key, partition_key, delete_on_release: delete_on_release)
      end

      request = {
        table_name: @table_name, key_condition_expression: "#{PK} = :pk",
        expression_attribute_names: { PK => @partition_key_name }, expression_attribute_values: { ":pk" => s(partition_key) }
      }
      loop do
        page = @dynamodb.query(request)
        page.items.each { |item| yield lock_from_scanned(partition_key, delete_on_release, item) }
        break if page.last_evaluated_key.nil? || page.last_evaluated_key.empty?

        request[:exclusive_start_key] = page.last_evaluated_key
      end
    end

    # -- heartbeats ----------------------------------------------------------------------

    # Renew a lock's lease (and optionally change or remove its data). Raises
    # LockNotGrantedError if the lock expired, was released or was taken by someone else.
    def send_heartbeat(lock, lease_duration_to_ensure: nil, data: nil, delete_data: false)
      raise ArgumentError, "Cannot send heartbeat for nil lock" if lock.nil?
      raise ArgumentError, "data must not be given if delete_data is true" if delete_data && !data.nil?

      lease_ms = lease_duration_to_ensure.nil? ? @lease_duration_ms : Clock.ms(lease_duration_to_ensure)
      drop_lock(lock, "Cannot send heartbeat because lock is not granted") unless granted?(lock)
      lock.mutex.synchronize do
        drop_lock(lock, "Cannot send heartbeat because lock is not granted") unless granted?(lock)

        values = { ":rvn" => s(lock.record_version_number), ":on" => s(lock.owner_name) }
        names = { PK => @partition_key_name, LD => LEASE_DURATION, RVN => RECORD_VERSION_NUMBER, ON => OWNER_NAME }
        condition = if @sort_key_name
                      names[SK] = @sort_key_name
                      PK_SK_EXISTS_OWNER_SAME_RVN_SAME
                    else
                      PK_EXISTS_OWNER_SAME_RVN_SAME
                    end
        rvn = SecureRandom.uuid
        values[":newRvn"] = s(rvn)
        values[":ld"] = s(lease_ms.to_s)
        expression = UPDATE_LEASE_AND_RVN
        if delete_data
          names[D] = DATA
          expression = UPDATE_LEASE_AND_RVN_REMOVE_DATA
        elsif !data.nil?
          names[D] = DATA
          values[":d"] = b(data)
          expression = UPDATE_LEASE_AND_RVN_AND_DATA
        end
        begin
          last_update = Clock.millisecond_time
          @dynamodb.update_item(table_name: @table_name, key: keys(lock.partition_key, lock.sort_key),
                                condition_expression: condition, update_expression: expression,
                                expression_attribute_names: names, expression_attribute_values: values)
          lock.update_record_version_number(rvn, last_update, lease_ms)
          if delete_data
            lock.update_data(nil)
          elsif !data.nil?
            lock.update_data(data.b)
          end
        rescue Aws::DynamoDB::Errors::ConditionalCheckFailedException
          drop_lock(lock, "Someone else acquired the lock, so we will stop heartbeating it")
        rescue Aws::Errors::ServiceError => e
          raise unless @hold_lock_on_service_unavailable && service_unavailable?(e)

          @logger.info("DynamoDB Service Unavailable. Holding the lock.")
          lock.update_lookup_time(Clock.millisecond_time)
        end
      end
      nil
    end

    # -- lifecycle ----------------------------------------------------------------------

    # Release every held lock and stop the heartbeat thread.
    def close
      release_all_locks
    ensure
      if @background
        @shutting_down.stop
        @background.join
      end
    end

    private

    # -- attribute values: the SDK client takes plain Ruby values by default
    #    (simple_attributes: true), or typed values ({ s: "..." }) when it is off.

    def s(value)
      @simple ? value : { s: value }
    end

    def b(value)
      @simple ? StringIO.new(value.b) : { b: value.b }
    end

    def read_s(attr)
      return nil if attr.nil?
      return attr if attr.is_a?(String)
      return attr[:s] || attr["S"] if attr.is_a?(Hash)

      attr.respond_to?(:s) ? attr.s : attr.to_s
    end

    def read_b(attr)
      return nil if attr.nil?
      return attr.string.b if attr.is_a?(StringIO)
      return (attr.rewind || attr.read).b if attr.respond_to?(:read) && attr.respond_to?(:rewind)
      return attr.b if attr.is_a?(String)
      return (attr[:b] || attr["B"])&.b if attr.is_a?(Hash)

      value = attr.respond_to?(:b) ? attr.b : nil
      value = value.string if value.is_a?(StringIO)
      value&.b
    end

    def granted?(lock)
      !lock.expired? && lock.owner_name == @owner_name && !lock.released?
    end

    def drop_lock(lock, message)
      @state.synchronize { @locks.delete(lock.unique_identifier) }
      remove_session_monitor(lock.unique_identifier)
      raise LockNotGrantedError, message
    end

    def service_unavailable?(error)
      status = error.respond_to?(:context) && error.context&.http_response&.status_code
      status == 503 || error.code.to_s == "ServiceUnavailable"
    end

    # rubocop:disable Metrics/ParameterLists
    def acquire(partition_key, sort_key, data, replace_data, delete_lock_on_release, only_if_exists, refresh_period,
                additional_time, additional_attributes, update_existing, consistent, skip_blocking_wait, reentrant,
                safe_time, callback)
      raise ArgumentError, "Cannot acquire lock when key is nil" if partition_key.nil?

      check_sort_key(sort_key)
      if reentrant && lock?(partition_key, sort_key)
        held = get_lock(partition_key, sort_key)
        return held if held && !held.expired?
      end
      extra = (additional_attributes || {}).transform_keys(&:to_s)
      reserved = [@partition_key_name, OWNER_NAME, LEASE_DURATION, RECORD_VERSION_NUMBER, DATA]
      reserved << @sort_key_name if @sort_key_name
      unless (reserved & extra.keys).empty?
        raise ArgumentError, "Additional attribute cannot be one of the following types: " \
                             "#{@partition_key_name}, #{OWNER_NAME}, #{LEASE_DURATION}, #{RECORD_VERSION_NUMBER}, #{DATA}"
      end
      ms_to_wait = additional_time.nil? ? DEFAULT_BUFFER_MS : Clock.ms(additional_time)
      refresh_ms = refresh_period.nil? ? DEFAULT_BUFFER_MS : Clock.ms(refresh_period)
      monitor = nil
      unless safe_time.nil?
        safe_ms = Clock.ms(safe_time)
        raise ArgumentError, "safe_time_without_heartbeat must be greater than the heartbeat period" if safe_ms <= @heartbeat_period_ms
        raise ArgumentError, "safe_time_without_heartbeat must be less than the lock's lease duration" if safe_ms >= @lease_duration_ms

        monitor = SessionMonitor.new(safe_ms, callback)
      end

      start = Clock.millisecond_time
      trying = nil
      slept_one_lease = false
      loop do
        begin
          begin
            existing = get_lock_from_dynamodb(partition_key, sort_key, delete_lock_on_release: delete_lock_on_release)
            raise LockNotGrantedError, "Lock does not exist." if only_if_exists && existing.nil?

            known_expired = false
            if skip_blocking_wait && existing && !existing.expired?
              known_expired = observed_lock_expired?(existing)
              raise LockCurrentlyUnavailableError, "The lock being requested is being held by another client." unless known_expired

              trying = existing
            end

            new_data = replace_data ? data : existing&.data
            new_data = data if new_data.nil?
            item = extra.dup
            item[@partition_key_name] = s(partition_key)
            item[OWNER_NAME] = s(@owner_name)
            item[LEASE_DURATION] = s(@lease_duration_ms.to_s)
            rvn = SecureRandom.uuid
            item[RECORD_VERSION_NUMBER] = s(rvn)
            item[@sort_key_name] = s(sort_key) if @sort_key_name
            item[DATA] = b(new_data) unless new_data.nil?

            opts = { partition_key: partition_key, sort_key: sort_key, delete_lock_on_release: delete_lock_on_release,
                     monitor: monitor, data: new_data&.b, item: item, rvn: rvn, additional_attributes: extra }
            return upsert_new_lock(opts, update_existing) if existing.nil? && !only_if_exists
            return upsert_released_lock(opts, existing, update_existing, consistent) if existing&.released?

            if trying.nil?
              # Someone holds the lock: watch it for a lease period.
              trying = existing
              unless slept_one_lease
                slept_one_lease = true
                ms_to_wait += existing.lease_duration_ms
              end
            elsif trying.record_version_number == existing.record_version_number
              return upsert_expired_lock(opts, existing, update_existing) if known_expired || trying.expired?
            else
              # The owner heartbeated (or someone else took it): start over.
              trying = existing
            end
          rescue Aws::DynamoDB::Errors::ConditionalCheckFailedException => e
            @logger.debug("Someone else acquired the lock: #{e.message}")
            if skip_blocking_wait
              raise LockCurrentlyUnavailableError, "Could not acquire lock because someone else acquired it"
            end

            raise LockNotGrantedError, "Could not acquire lock because someone else acquired it"
          rescue Aws::DynamoDB::Errors::ProvisionedThroughputExceededException
            raise LockNotGrantedError, "Could not acquire lock because provisioned throughput for the table exceeded"
          rescue Seahorse::Client::NetworkingError => e
            # Network trouble talking to DynamoDB: keep trying until the time runs out.
            @logger.warn("Could not acquire lock because of a client side failure talking to DynamoDB: #{e.message}")
          end
        rescue LockCurrentlyUnavailableError
          raise # skip_blocking_wait: never wait
        rescue LockNotGrantedError
          raise if Clock.millisecond_time - start > ms_to_wait
        end
        elapsed = Clock.millisecond_time - start
        raise LockNotGrantedError, "Didn't acquire lock after sleeping for #{elapsed} milliseconds" if elapsed > ms_to_wait

        sleep(refresh_ms / 1000.0)
      end
    end
    # rubocop:enable Metrics/ParameterLists

    def observed_lock_expired?(lock)
      @state.synchronize do
        ident = lock.unique_identifier
        cached = @not_my_locks[ident]
        return cached[:lookup_time_ms] + cached[:lease_duration_ms] < Clock.millisecond_time if cached && cached[:rvn] == lock.record_version_number

        evict_not_my_locks if @not_my_locks.length >= @max_lock_observation_cache_size
        @not_my_locks.delete(ident)
        @not_my_locks[ident] = { rvn: lock.record_version_number, lookup_time_ms: lock.lookup_time_ms,
                                 lease_duration_ms: lock.lease_duration_ms }
        false
      end
    end

    def evict_not_my_locks
      now = Clock.millisecond_time
      @not_my_locks.delete_if { |_, obs| now - obs[:lookup_time_ms] > obs[:lease_duration_ms] * 2 }
      remaining = @not_my_locks.length - @max_lock_observation_cache_size + 1
      @not_my_locks.keys.first([remaining, 0].max).each { |key| @not_my_locks.delete(key) }
    end

    def keys(partition_key, sort_key)
      key = { @partition_key_name => s(partition_key) }
      key[@sort_key_name] = s(sort_key) if @sort_key_name && !sort_key.nil?
      key
    end

    def update_expression(item, names, values)
      parts = item.each_with_index.map do |(name, value), i|
        names["#k#{i}"] = name
        values[":v#{i}"] = value
        "#k#{i}=:v#{i}"
      end
      "SET #{parts.join(',')}"
    end

    def without_keys(item)
      item.reject { |name, _| name == @partition_key_name || (@sort_key_name && name == @sort_key_name) }
    end

    def upsert_new_lock(opts, update_existing)
      names = { PK => @partition_key_name }
      condition = if @sort_key_name
                    names[SK] = @sort_key_name
                    ACQUIRE_NEW_PK_SK
                  else
                    ACQUIRE_NEW_PK
                  end
      if update_existing
        values = {}
        expression = update_expression(without_keys(opts[:item]), names, values)
        return write_and_monitor(opts, :update_item,
                                 table_name: @table_name, key: keys(opts[:partition_key], opts[:sort_key]),
                                 update_expression: expression, expression_attribute_names: names,
                                 expression_attribute_values: values, condition_expression: condition)
      end
      write_and_monitor(opts, :put_item, table_name: @table_name, item: opts[:item], condition_expression: condition,
                                         expression_attribute_names: names)
    end

    def upsert_released_lock(opts, existing, update_existing, consistent)
      names = {}
      values = {}
      if consistent
        values[":rvn"] = s(existing.record_version_number)
        names[RVN] = RECORD_VERSION_NUMBER
      end
      names[PK] = @partition_key_name
      names[IR] = IS_RELEASED
      condition = if @sort_key_name
                    names[SK] = @sort_key_name
                    consistent ? PK_SK_EXISTS_RVN_SAME_AND_IS_RELEASED : PK_SK_EXISTS_AND_IS_RELEASED
                  else
                    consistent ? PK_EXISTS_RVN_SAME_AND_IS_RELEASED : PK_EXISTS_AND_IS_RELEASED
                  end
      values[":ir"] = s(IS_RELEASED_VALUE)
      replace_existing(opts, existing, update_existing, condition, names, values)
    end

    def upsert_expired_lock(opts, existing, update_existing)
      values = { ":rvn" => s(existing.record_version_number) }
      names = { PK => @partition_key_name, RVN => RECORD_VERSION_NUMBER }
      condition = if @sort_key_name
                    names[SK] = @sort_key_name
                    PK_SK_EXISTS_RVN_SAME
                  else
                    PK_EXISTS_RVN_SAME
                  end
      names[IR] = IS_RELEASED if update_existing
      replace_existing(opts, existing, update_existing, condition, names, values)
    end

    def replace_existing(opts, existing, update_existing, condition, names, values)
      if update_existing
        names[IR] = IS_RELEASED
        expression = update_expression(without_keys(opts[:item]), names, values) + REMOVE_IS_RELEASED
        return write_and_monitor(opts, :update_item,
                                 table_name: @table_name, key: keys(existing.partition_key, existing.sort_key),
                                 update_expression: expression, expression_attribute_names: names,
                                 expression_attribute_values: values, condition_expression: condition)
      end
      write_and_monitor(opts, :put_item, table_name: @table_name, item: opts[:item], condition_expression: condition,
                                         expression_attribute_names: names, expression_attribute_values: values)
    end

    def write_and_monitor(opts, operation, request)
      last_updated = Clock.millisecond_time
      @dynamodb.public_send(operation, request)
      lock = LockItem.new(client: self, partition_key: opts[:partition_key], sort_key: opts[:sort_key],
                          data: opts[:data], delete_lock_on_release: opts[:delete_lock_on_release],
                          owner_name: @owner_name, lease_duration_ms: @lease_duration_ms, lookup_time_ms: last_updated,
                          record_version_number: opts[:rvn], released: false, session_monitor: opts[:monitor],
                          additional_attributes: opts[:additional_attributes])
      @state.synchronize do
        @locks[lock.unique_identifier] = lock
        @not_my_locks.delete(lock.unique_identifier)
      end
      try_add_session_monitor(lock.unique_identifier, lock)
      lock
    end

    def lock_from_scanned(partition_key, delete_on_release, item)
      sort_key = @sort_key_name && item.key?(@sort_key_name) ? read_s(item[@sort_key_name]) : nil
      lock_from_item(partition_key, sort_key, delete_on_release, item)
    end

    def lock_from_item(partition_key, sort_key, delete_lock_on_release, raw)
      item = raw.to_h.dup
      data = read_b(item.delete(DATA))
      owner = read_s(item.delete(OWNER_NAME)) || ""
      lease = (read_s(item.delete(LEASE_DURATION)) || "0").to_i
      rvn = read_s(item.delete(RECORD_VERSION_NUMBER)) || ""
      released = item.key?(IS_RELEASED)
      item.delete(IS_RELEASED)
      item.delete(@partition_key_name)
      # Like the Java client, the sort key stays among the additional attributes.
      LockItem.new(client: self, partition_key: partition_key, sort_key: sort_key, data: data,
                   delete_lock_on_release: delete_lock_on_release, owner_name: owner, lease_duration_ms: lease,
                   lookup_time_ms: Clock.millisecond_time, record_version_number: rvn, released: released,
                   session_monitor: nil, additional_attributes: item)
    end

    def check_sort_key(sort_key)
      raise ArgumentError, "The lock table has a sort key (#{@sort_key_name}); pass sort_key" if @sort_key_name && sort_key.nil?
      raise ArgumentError, "The lock table has no sort key; do not pass sort_key" if @sort_key_name.nil? && !sort_key.nil?
    end

    def run_heartbeats
      until @shutting_down.stopped?
        begin_ms = Clock.millisecond_time
        working = @state.synchronize { @locks.values }
        working.each do |lock|
          send_heartbeat(lock)
        rescue LockNotGrantedError => e
          @logger.debug("Heartbeat failed for #{lock.unique_identifier}: #{e.message}")
        rescue StandardError => e
          @logger.warn("Exception sending heartbeat for #{lock.unique_identifier}: #{e.message}")
        end
        elapsed = Clock.millisecond_time - begin_ms
        break if @shutting_down.wait([@heartbeat_period_ms - elapsed, 0].max / 1000.0)
      end
    end

    def try_add_session_monitor(name, lock)
      remove_session_monitor(name)
      monitor = lock.session_monitor
      return if monitor.nil? || monitor.callback.nil?

      stop = StopSignal.new
      thread = Thread.new do
        loop do
          wait_ms = begin
            lock.ms_until_danger_zone
          rescue Error
            break
          end
          if wait_ms.positive?
            break if stop.wait(wait_ms / 1000.0)

            next
          end
          monitor.run_callback
          @state.synchronize do
            current = @session_monitors[name]
            @session_monitors.delete(name) if current && current[0] == Thread.current
          end
          break
        end
      end
      @state.synchronize { @session_monitors[name] = [thread, stop] }
    end

    def remove_session_monitor(name)
      entry = @state.synchronize { @session_monitors.delete(name) }
      return if entry.nil?

      thread, stop = entry
      stop.stop
      thread.join unless thread == Thread.current
    end
  end
end
