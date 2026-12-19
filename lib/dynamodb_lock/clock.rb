# frozen_string_literal: true

module DynamoDBLock
  # @api private
  module Clock
    module_function

    # A monotonic clock in milliseconds, like the Java client's System.nanoTime() / 1000000.
    def millisecond_time
      Process.clock_gettime(Process::CLOCK_MONOTONIC, :millisecond)
    end

    def unique_identifier(partition_key, sort_key)
      sk = sort_key.nil? ? "null" : "#{sort_key.length}:#{sort_key}"
      "pk:#{partition_key.length}:#{partition_key}|sk:#{sk}"
    end

    def ms(seconds)
      (seconds * 1000).round
    end
  end

  # Something to wait on that can be woken early: the wait returns true when stopped.
  # @api private
  class StopSignal
    def initialize
      @mutex = Mutex.new
      @condition = ConditionVariable.new
      @stopped = false
    end

    def stop
      @mutex.synchronize do
        @stopped = true
        @condition.broadcast
      end
    end

    def stopped?
      @mutex.synchronize { @stopped }
    end

    # Wait up to +seconds+; true if stop was called.
    def wait(seconds)
      deadline = Clock.millisecond_time + (seconds * 1000)
      @mutex.synchronize do
        until @stopped
          left = deadline - Clock.millisecond_time
          break if left <= 0

          @condition.wait(@mutex, left / 1000.0)
        end
        @stopped
      end
    end
  end
end
