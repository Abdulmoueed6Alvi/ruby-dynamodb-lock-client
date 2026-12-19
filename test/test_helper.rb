# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)
require "minitest/autorun"
require "net/http"
require "socket"
require "dynamodb_lock_client"

# A moto DynamoDB server for the whole test run. Set MOTO_PYTHON to the Python
# that has moto[server] installed (default "python3").
module MotoServer
  class << self
    attr_reader :endpoint

    def start
      return if @endpoint

      port = TCPServer.open("127.0.0.1", 0) { |s| s.addr[1] }
      python = ENV.fetch("MOTO_PYTHON", "python3")
      @pid = Process.spawn(python, "-m", "moto.server", "-H", "127.0.0.1", "-p", port.to_s,
                           out: File::NULL, err: File::NULL)
      @endpoint = "http://127.0.0.1:#{port}"
      deadline = Time.now + 30
      begin
        Net::HTTP.get(URI("#{@endpoint}/moto-api/"))
      rescue SystemCallError, EOFError, Net::ReadTimeout
        raise "moto server did not start (is moto[server] installed for #{python}?)" if Time.now > deadline

        sleep 0.1
        retry
      end
      Minitest.after_run { stop }
    end

    def stop
      Process.kill("TERM", @pid)
      Process.wait(@pid)
    rescue SystemCallError
      nil
    end

    # moto keeps its state per process, so every test starts from an empty account.
    def reset
      Net::HTTP.post(URI("#{@endpoint}/moto-api/reset"), "")
    end

    def client(**options)
      Aws::DynamoDB::Client.new(region: "us-east-1", endpoint: @endpoint,
                                credentials: Aws::Credentials.new("testing", "testing"), **options)
    end
  end
end

MotoServer.start
