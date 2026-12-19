# frozen_string_literal: true

require "aws-sdk-dynamodb"
require_relative "dynamodb_lock/version"
require_relative "dynamodb_lock/errors"
require_relative "dynamodb_lock/clock"
require_relative "dynamodb_lock/lock_item"
require_relative "dynamodb_lock/client"

# Distributed locks on DynamoDB for Ruby, compatible with AWS's Java DynamoDB
# Lock Client.
#
#   dynamodb = Aws::DynamoDB::Client.new
#   locks = DynamoDBLock::Client.new(dynamodb, "locks")
#   locks.acquire_lock("nightly-report") do |lock|
#     # only one process at a time runs this
#   end
module DynamoDBLock
end
