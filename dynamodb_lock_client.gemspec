# frozen_string_literal: true

require_relative "lib/dynamodb_lock/version"

Gem::Specification.new do |spec|
  spec.name = "dynamodb_lock_client"
  spec.version = DynamoDBLock::VERSION
  spec.authors = ["Abdul Moueed Alvi"]
  spec.summary = "Distributed locks on DynamoDB for Ruby, compatible with AWS's Java DynamoDB Lock Client."
  spec.description = "Leases with background heartbeats, takeover of locks whose owner died, data stored with the " \
                     "lock, sort-key tables and session monitors. Uses the same table layout and protocol as " \
                     "AWS's Java dynamodb-lock-client, so Ruby, Java, Python and Node.js services can share locks."
  spec.homepage = "https://github.com/Abdulmoueed6Alvi/ruby-dynamodb-lock-client"
  spec.license = "Apache-2.0"
  spec.required_ruby_version = ">= 3.0"

  spec.metadata = {
    "homepage_uri" => spec.homepage,
    "source_code_uri" => spec.homepage,
    "changelog_uri" => "#{spec.homepage}/blob/main/CHANGELOG.md",
    "bug_tracker_uri" => "#{spec.homepage}/issues",
    "rubygems_mfa_required" => "true"
  }

  spec.files = Dir["lib/**/*.rb"] + %w[README.md LICENSE NOTICE CHANGELOG.md]
  spec.require_paths = ["lib"]

  spec.add_dependency "aws-sdk-dynamodb", "~> 1.0"
end
