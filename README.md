# dynamodb_lock_client

[![CI](https://github.com/Abdulmoueed6Alvi/ruby-dynamodb-lock-client/actions/workflows/ci.yml/badge.svg)](https://github.com/Abdulmoueed6Alvi/ruby-dynamodb-lock-client/actions/workflows/ci.yml)
[![Gem Version](https://img.shields.io/gem/v/dynamodb_lock_client.svg)](https://rubygems.org/gems/dynamodb_lock_client)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Distributed locks on DynamoDB for Ruby, compatible with AWS's
[DynamoDB Lock Client for Java](https://github.com/awslabs/amazon-dynamodb-lock-client). Ruby services can lock the
same items, in the same table, as Java services (and as Python services using
[pydynamolock](https://pypi.org/project/pydynamolock/) or Node.js services using
[dynamolock](https://www.npmjs.com/package/dynamolock)).

```ruby
require "dynamodb_lock_client"

dynamodb = Aws::DynamoDB::Client.new
locks = DynamoDBLock::Client.new(dynamodb, "locks")   # lease 20 s, heartbeat every 5 s

locks.acquire_lock("nightly-report") do |lock|
  # Only one process at a time gets here. A background thread renews the lease
  # while the block runs, and the lock is released when it ends.
end

locks.close   # releases anything still held and stops the heartbeat thread
```

## Why

AWS's Java lock client is the reference way to lock with DynamoDB: leases, heartbeats, and safe takeover when the
owner dies. Ruby had DynamoDB lock gems, but each stores locks its own way (an `expires` attribute, a process id), so
a Ruby worker could not respect a lock held by a Java service, or the other way round.

This gem is a port of the Java client 1.3.0 with the same table layout, attribute names (`ownerName`,
`leaseDuration`, `recordVersionNumber`, `data`, `isReleased`) and conditional writes. The test suite runs the real
Java client against the same table: each side blocks the other while it holds a lock, sees its owner and data, and
takes over when the other dies.

## Install

```sh
bundle add dynamodb_lock_client
```

Ruby 3.0 or newer. It uses the `aws-sdk-dynamodb` gem, with your usual AWS credentials and region.

## Usage

### The lock table

```ruby
DynamoDBLock::Client.create_lock_table(dynamodb, "locks", wait: true)   # on-demand billing, partition key "key"
DynamoDBLock::Client.create_lock_table(dynamodb, "locks", read_capacity: 5, write_capacity: 5)
```

Or create it any other way, with a string partition key (named `key` by default; pass `partition_key_name:`). An
existing table used by the Java client works as it is.

### Acquiring and releasing

```ruby
lock = locks.acquire_lock("orders")              # waits while someone else holds it
# ... work ...
locks.release_lock(lock)                         # or lock.release

locks.try_acquire_lock("orders", additional_time_to_wait_for_lock: 0)   # nil if it is taken
locks.acquire_lock("orders", skip_blocking_wait: true)                  # raises at once if it is taken
locks.lock?("orders")                            # does this client hold it?
locks.get_lock("orders")&.owner_name             # who holds it (from the table)
```

When the lock is held, `acquire_lock` watches it. If its record version number does not change for a whole lease
duration, the owner stopped heartbeating (it crashed or lost its connection) and the lock is taken over. The call
gives up with `DynamoDBLock::LockNotGrantedError` after that lease plus `additional_time_to_wait_for_lock`
(default 1 second).

### Options

```ruby
locks = DynamoDBLock::Client.new(
  dynamodb, "locks",
  owner_name: "worker-1",                      # default: host name + random UUID
  lease_duration: 20,                          # seconds a lock stays held without a heartbeat
  heartbeat_period: 5,                         # at most half the lease; a quarter or less is better
  create_heartbeat_background_thread: true,    # false: call send_heartbeat yourself
  sort_key_name: nil,                          # for tables with a sort key
  hold_lock_on_service_unavailable: false,     # keep locks when DynamoDB answers 503
  logger: Logger.new($stdout)
)

locks.acquire_lock(
  "orders",
  data: "any bytes",                    # stored with the lock, readable by other clients
  delete_lock_on_release: false,        # keep the item (and its data) when releasing
  refresh_period: 1,                    # seconds between checks while waiting
  additional_time_to_wait_for_lock: 1,
  reentrant: true,                      # return the lock this client already holds
  safe_time_without_heartbeat: 12,      # with a callback: warn before the lease runs out
  session_monitor_callback: -> { warn "lock about to expire" }
)
```

All times are in seconds (Integer or Float). The table stores them in milliseconds, like the Java client.

### Heartbeats and data

```ruby
locks.send_heartbeat(lock)                        # renew now
locks.send_heartbeat(lock, data: "progress: 50%") # renew and change the data
locks.send_heartbeat(lock, delete_data: true)
lock.ensure(30)                                   # make sure 30 s of lease are left
lock.expired?
```

### Sort keys, scans and queries

```ruby
locks = DynamoDBLock::Client.new(dynamodb, "locks", partition_key_name: "pk", sort_key_name: "sk")
locks.acquire_lock("tenant-42", sort_key: "invoice-7")
locks.get_locks_by_partition_key("tenant-42").map(&:sort_key)
locks.get_all_locks_from_dynamodb.each { |lock| puts "#{lock.partition_key} held by #{lock.owner_name}" }
```

### Attribute values

`Aws::DynamoDB::Client` takes plain Ruby values by default (`simple_attributes: true`). The lock client works in that
mode and with `simple_attributes: false`. Give `additional_attributes:` in the form your client takes.

## Development

```sh
bundle install
pip install "moto[server]"     # a local DynamoDB for the tests
bundle exec rake test          # MOTO_PYTHON=/path/to/python if moto is not in python3
```

The Java interop tests also need Java 11+ and Maven, and are skipped without them.

## License

Apache-2.0, like the Java client it ports; see [LICENSE](LICENSE) and [NOTICE](NOTICE). This project is not
affiliated with or endorsed by Amazon Web Services.
