# frozen_string_literal: true

module DynamoDBLock
  # @api private
  class SessionMonitor
    attr_reader :safe_time_ms, :callback

    def initialize(safe_time_ms, callback)
      @safe_time_ms = safe_time_ms
      @callback = callback
    end

    def ms_until_danger_zone(last_update_ms)
      last_update_ms + @safe_time_ms - Clock.millisecond_time
    end

    def run_callback
      Thread.new { @callback.call } if @callback
    end
  end

  # A lock: the record this client read from or wrote to the lock table.
  class LockItem
    attr_reader :partition_key, :sort_key, :data, :owner_name, :lease_duration_ms, :lookup_time_ms,
                :record_version_number, :additional_attributes, :delete_lock_on_release

    # @api private
    attr_reader :mutex, :session_monitor

    # @api private
    def initialize(client:, partition_key:, sort_key:, data:, delete_lock_on_release:, owner_name:,
                   lease_duration_ms:, lookup_time_ms:, record_version_number:, released:, session_monitor:,
                   additional_attributes:)
      @client = client
      @partition_key = partition_key
      @sort_key = sort_key
      @data = data
      @delete_lock_on_release = delete_lock_on_release
      @owner_name = owner_name
      @lease_duration_ms = lease_duration_ms
      @lookup_time_ms = lookup_time_ms
      @record_version_number = record_version_number
      @released = released
      @session_monitor = session_monitor
      @additional_attributes = additional_attributes.dup
      @mutex = Monitor.new
    end

    # The lease duration in seconds.
    def lease_duration
      @lease_duration_ms / 1000.0
    end

    def unique_identifier
      Clock.unique_identifier(@partition_key, @sort_key)
    end

    # True if the lock was released (or marked released in the table when it was read).
    def released?
      @released
    end

    # True if the lease ran out since the last heartbeat (or the lock was released).
    def expired?
      return true if @released

      Clock.millisecond_time - @lookup_time_ms > @lease_duration_ms
    end

    # Make sure the lock stays held for at least +lease_duration+ more seconds, heartbeating if needed.
    def ensure(lease_duration)
      raise LockNotGrantedError, "Lock is released" if @released

      needed_ms = Clock.ms(lease_duration)
      return unless @lease_duration_ms - (Clock.millisecond_time - @lookup_time_ms) <= needed_ms

      @client.send_heartbeat(self, lease_duration_to_ensure: lease_duration)
    end

    # True once the session monitor's safe time without a heartbeat has passed.
    def about_to_expire?
      ms_until_danger_zone <= 0
    end

    def ms_until_danger_zone
      raise SessionMonitorNotSetError, "SessionMonitor is not set" if @session_monitor.nil?
      raise Error, "Lock is already released" if @released

      @session_monitor.ms_until_danger_zone(@lookup_time_ms)
    end

    # Release the lock (see Client#release_lock).
    def release(**options)
      @client.release_lock(self, **options)
    end
    alias close release

    # @api private
    def update_record_version_number(rvn, lookup_time_ms, lease_duration_ms)
      @record_version_number = rvn
      @lookup_time_ms = lookup_time_ms
      @lease_duration_ms = lease_duration_ms
    end

    # @api private
    def update_lookup_time(lookup_time_ms)
      @lookup_time_ms = lookup_time_ms
    end

    # @api private
    def update_data(data)
      @data = data
    end

    # @api private
    def mark_released
      @released = true
    end

    def inspect
      "#<DynamoDBLock::LockItem partition_key=#{@partition_key.inspect} sort_key=#{@sort_key.inspect} " \
        "owner_name=#{@owner_name.inspect} lease_duration_ms=#{@lease_duration_ms} " \
        "record_version_number=#{@record_version_number.inspect} released=#{@released}>"
    end
  end
end
