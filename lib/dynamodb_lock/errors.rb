# frozen_string_literal: true

module DynamoDBLock
  # Base class for the errors of this gem.
  class Error < StandardError; end

  # The lock could not be acquired (or kept) in time.
  class LockNotGrantedError < Error; end

  # The lock is held by someone else and skip_blocking_wait: true was given.
  class LockCurrentlyUnavailableError < LockNotGrantedError; end

  # The lock table does not exist or is not active.
  class LockTableDoesNotExistError < Error; end

  # A session monitor was used on a lock that was acquired without one.
  class SessionMonitorNotSetError < Error; end
end
