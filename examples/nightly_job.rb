# frozen_string_literal: true

# Run the same script on several machines: only one of them does the work.
#   ruby examples/nightly_job.rb
# Uses your usual AWS credentials and region, and a table named "locks"
# (DynamoDBLock::Client.create_lock_table makes one).

require "dynamodb_lock_client"

dynamodb = Aws::DynamoDB::Client.new
locks = DynamoDBLock::Client.new(dynamodb, "locks", lease_duration: 20, heartbeat_period: 5)

begin
  ran = locks.try_acquire_lock("nightly-report", additional_time_to_wait_for_lock: 0) do |lock|
    puts "#{locks.owner_name} holds #{lock.partition_key}, working..."
    sleep 10 # the background thread heartbeats the lock meanwhile
    true
  end
  puts "another machine is running it" unless ran
ensure
  locks.close
end
