# frozen_string_literal: true

require "bundler/gem_tasks"
require "rake/testtask"

# The tests need a moto DynamoDB server: pip install "moto[server]" and set
# MOTO_PYTHON if that Python is not "python3".
Rake::TestTask.new(:test) do |t|
  t.libs << "test" << "lib"
  t.test_files = FileList["test/*_test.rb"]
  t.warning = true
end

task default: :test
