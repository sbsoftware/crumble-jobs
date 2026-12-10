require "./spec_helper"
require "file_utils"
require "uuid"

describe "Worker signal shutdown" do
  binary = File.join(Dir.tempdir, "crumble-jobs-signal-worker-#{UUID.random}")

  before_all do
    Process.run("crystal", ["build", "spec/support/signal_worker.cr", "-o", binary], error: Process::Redirect::Inherit).success?.should be_true
  end

  after_all do
    File.delete(binary) if File.exists?(binary)
  end

  ["idle", "150", "5000"].each do |duration|
    it "exits after SIGTERM with job duration #{duration}ms" do
      queue_root = File.join(Dir.tempdir, "crumble-jobs-signal-#{UUID.random}")
      process = Process.new(binary, [queue_root, duration], output: Process::Redirect::Pipe, error: Process::Redirect::Inherit)
      waiting = false
      begin
        ready = Channel(String?).new(1)
        spawn { ready.send(process.output.gets) }
        select
        when line = ready.receive
          line.should eq("started")
        when timeout(5.seconds)
          fail "worker did not start"
        end

        started = Time.instant
        process.signal(Signal::TERM)
        exited = Channel(Process::Status).new(1)
        waiting = true
        spawn { exited.send(process.wait) }
        select
        when status = exited.receive
          status.success?.should be_true
        when timeout(3.seconds)
          fail "worker did not exit after SIGTERM"
        end
        elapsed = Time.instant - started
        if duration == "idle"
          (elapsed < 300.milliseconds).should be_true
        elsif duration == "150"
          (elapsed >= 75.milliseconds).should be_true
          Dir.children(File.join(queue_root, "processing")).should be_empty
          Dir.children(File.join(queue_root, "ready")).should be_empty
        else
          (elapsed >= 300.milliseconds).should be_true
          (elapsed < 2.seconds).should be_true
          Dir.children(File.join(queue_root, "ready")).size.should eq(1)
        end
      ensure
        process.signal(Signal::KILL) unless process.terminated?
        process.wait unless waiting
        FileUtils.rm_r(queue_root) if Dir.exists?(queue_root)
      end
    end
  end
end
