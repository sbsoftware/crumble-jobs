require "../../src/crumble-jobs"

class SignalWorkerJob < Crumble::Jobs::Job
  def perform : Nil
    puts "started"
    STDOUT.flush
    sleep ARGV[1].to_i.milliseconds
    puts "finished"
    STDOUT.flush
  end
end

queue = Crumble::Jobs::FileQueue.new(ARGV[0], poll_interval: 1.millisecond)
queue.enqueue(SignalWorkerJob.new.to_payload) unless ARGV[1] == "idle"
worker = Crumble::Jobs::Worker.new(queue: queue, poll_interval: 50.milliseconds, shutdown_timeout: 400.milliseconds)
spawn { worker.start }
if ARGV[1] == "idle"
  sleep 100.milliseconds
  puts "started"
  STDOUT.flush
end
# Simulate a host server whose main fiber remains blocked after the worker stops.
sleep
