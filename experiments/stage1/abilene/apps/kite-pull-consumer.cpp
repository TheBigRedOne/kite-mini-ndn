/* Standalone Stage I consumer adapted from original ndnSIM Consumer /
 * KitePullConsumer. This is experiment instrumentation, not a protocol change.
 */

#include <ndn-cxx/face.hpp>
#include <ndn-cxx/lp/nack.hpp>
#include <ndn-cxx/lp/tags.hpp>
#include <ndn-cxx/util/scheduler.hpp>
#include <ndn-cxx/util/time.hpp>

#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>

#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>

namespace {

ndn::time::nanoseconds
monotonicNow()
{
  return ndn::time::duration_cast<ndn::time::nanoseconds>(
    ndn::time::steady_clock::now().time_since_epoch());
}

class JsonlLogger
{
public:
  explicit
  JsonlLogger(const std::string& path)
    : m_out(path, std::ios::out | std::ios::trunc)
  {
  }

  void
  write(const std::string& line)
  {
    m_out << line << std::endl;
  }

private:
  std::ofstream m_out;
};

class KitePullConsumer
{
public:
  KitePullConsumer(ndn::Face& face, ndn::Scheduler& scheduler, JsonlLogger& logger,
                   ndn::Name prefix, double frequency, ndn::time::milliseconds lifetime,
                   ndn::time::milliseconds duration)
    : m_face(face)
    , m_scheduler(scheduler)
    , m_logger(logger)
    , m_prefix(std::move(prefix))
    , m_frequency(frequency)
    , m_lifetime(lifetime)
    , m_duration(duration)
    , m_rto(2000) // original scenario InitialEstimation = retxTime = 2s
  {
  }

  void
  start()
  {
    m_start = ndn::time::steady_clock::now();
    scheduleNextPacket(true);
    m_retxEvent = m_scheduler.schedule(ndn::time::milliseconds(50), [this] { checkRetxTimeout(); });
    m_stopEvent = m_scheduler.schedule(m_duration, [this] { stop(); });
  }

private:
  void
  scheduleNextPacket(bool first)
  {
    if (!m_running) {
      return;
    }
    if (first) {
      m_sendScheduled = true;
      m_sendEvent = m_scheduler.schedule(ndn::time::milliseconds(0), [this] { sendPacket(); });
      logScheduled();
      m_first = false;
    }
    else if (!m_sendScheduled) {
      auto interval = ndn::time::milliseconds(static_cast<int>(1000.0 / m_frequency));
      m_sendScheduled = true;
      m_sendEvent = m_scheduler.schedule(interval, [this] { sendPacket(); });
      logScheduled();
    }
  }

  void
  sendPacket()
  {
    m_sendEvent.release();
    m_sendScheduled = false;
    if (!m_running) {
      return;
    }

    bool retx = false;
    uint32_t seq = 0;
    if (!m_retxSeqs.empty()) {
      seq = *m_retxSeqs.begin();
      m_retxSeqs.erase(m_retxSeqs.begin());
      retx = true;
    }
    else {
      seq = m_seq++;
    }

    ndn::Name name(m_prefix);
    name.appendSequenceNumber(seq);
    ndn::Interest interest(name);
    interest.setInterestLifetime(m_lifetime);
    interest.setMustBeFresh(false);

    m_pending[seq] = ndn::time::steady_clock::now();
    m_face.expressInterest(interest,
                           [this, seq] (const ndn::Interest&, const ndn::Data& data) {
                             onData(seq, data);
                           },
                           [this, seq] (const ndn::Interest&, const ndn::lp::Nack& nack) {
                             logEvent("interest_nack", seq, false, static_cast<int>(nack.getReason()));
                           },
                           [this, seq] (const ndn::Interest&) {
                             logEvent("interest_timeout_face", seq, false, 0);
                           });

    logTx(seq, retx, name);
    scheduleNextPacket(false);
  }

  void
  checkRetxTimeout()
  {
    if (!m_running) {
      return;
    }
    auto now = ndn::time::steady_clock::now();
    for (auto it = m_pending.begin(); it != m_pending.end();) {
      if (now - it->second >= m_rto) {
        uint32_t seq = it->first;
        it = m_pending.erase(it);
        m_retxSeqs.insert(seq);
        logEvent("interest_timeout", seq, true, 0);
        scheduleNextPacket(false);
      }
      else {
        ++it;
      }
    }
    m_retxEvent = m_scheduler.schedule(ndn::time::milliseconds(50), [this] { checkRetxTimeout(); });
  }

  void
  onData(uint32_t seq, const ndn::Data& data)
  {
    m_pending.erase(seq);
    m_retxSeqs.erase(seq);
    std::ostringstream os;
    os << "{\"t_mono_ns\":" << monotonicNow().count()
       << ",\"event\":\"data_rx\",\"seq\":" << seq
       << ",\"name\":\"" << data.getName() << "\""
       << ",\"content_bytes\":" << data.getContent().value_size();
    auto hopCountTag = data.getTag<ndn::lp::HopCountTag>();
    if (hopCountTag != nullptr) {
      os << ",\"hop_count_present\":true,\"hop_count\":" << *hopCountTag;
    }
    else {
      os << ",\"hop_count_present\":false";
    }
    os << "}";
    m_logger.write(os.str());
  }

  void
  logScheduled()
  {
    std::ostringstream os;
    os << "{\"t_mono_ns\":" << monotonicNow().count()
       << ",\"event\":\"interest_scheduled\"}";
    m_logger.write(os.str());
  }

  void
  logTx(uint32_t seq, bool retx, const ndn::Name& name)
  {
    std::ostringstream os;
    os << "{\"t_mono_ns\":" << monotonicNow().count()
       << ",\"event\":\"interest_tx\",\"seq\":" << seq
       << ",\"retx\":" << (retx ? "true" : "false")
       << ",\"name\":\"" << name << "\"}";
    m_logger.write(os.str());
  }

  void
  logOutstanding(uint32_t seq)
  {
    std::ostringstream os;
    os << "{\"t_mono_ns\":" << monotonicNow().count()
       << ",\"event\":\"shutdown_outstanding\",\"seq\":" << seq << "}";
    m_logger.write(os.str());
  }

  void
  logEvent(const char* event, uint32_t seq, bool retx, int reason)
  {
    std::ostringstream os;
    os << "{\"t_mono_ns\":" << monotonicNow().count()
       << ",\"event\":\"" << event << "\",\"seq\":" << seq
       << ",\"retx\":" << (retx ? "true" : "false")
       << ",\"reason\":" << reason << "}";
    m_logger.write(os.str());
  }

  void
  stop()
  {
    m_running = false;
    m_sendEvent.cancel();
    m_retxEvent.cancel();
    std::set<uint32_t> outstanding;
    for (const auto& entry : m_pending) {
      outstanding.insert(entry.first);
    }
    outstanding.insert(m_retxSeqs.begin(), m_retxSeqs.end());
    for (uint32_t seq : outstanding) {
      logOutstanding(seq);
    }
    m_face.getIoContext().stop();
  }

private:
  ndn::Face& m_face;
  ndn::Scheduler& m_scheduler;
  JsonlLogger& m_logger;
  ndn::Name m_prefix;
  double m_frequency;
  ndn::time::milliseconds m_lifetime;
  ndn::time::milliseconds m_duration;
  ndn::time::milliseconds m_rto;
  ndn::time::steady_clock::time_point m_start;
  uint32_t m_seq = 0;
  bool m_first = true;
  bool m_running = true;
  bool m_sendScheduled = false;
  std::map<uint32_t, ndn::time::steady_clock::time_point> m_pending;
  std::set<uint32_t> m_retxSeqs;
  ndn::scheduler::ScopedEventId m_sendEvent;
  ndn::scheduler::ScopedEventId m_retxEvent;
  ndn::scheduler::ScopedEventId m_stopEvent;
};

} // namespace

int
main(int argc, char** argv)
{
  std::string prefix = "/rv/alice/photo";
  std::string logPath = "consumer-events.jsonl";
  double frequency = 1.0;
  int lifetimeMs = 2000;
  int durationMs = 40000;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    auto need = [&] (const char* name) {
      if (i + 1 >= argc) {
        throw std::runtime_error(std::string("missing value for ") + name);
      }
      return std::string(argv[++i]);
    };
    if (arg == "--prefix") {
      prefix = need("--prefix");
    }
    else if (arg == "--log") {
      logPath = need("--log");
    }
    else if (arg == "--frequency") {
      frequency = std::stod(need("--frequency"));
    }
    else if (arg == "--lifetime-ms") {
      lifetimeMs = std::stoi(need("--lifetime-ms"));
    }
    else if (arg == "--duration-ms") {
      durationMs = std::stoi(need("--duration-ms"));
    }
    else {
      std::cerr << "Unknown argument: " << arg << std::endl;
      return 2;
    }
  }

  try {
    boost::asio::io_context io;
    ndn::Face face(io);
    ndn::Scheduler scheduler(io);
    JsonlLogger logger(logPath);
    KitePullConsumer consumer(face, scheduler, logger, ndn::Name(prefix), frequency,
                              ndn::time::milliseconds(lifetimeMs),
                              ndn::time::milliseconds(durationMs));
    consumer.start();
    face.processEvents();
  }
  catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << std::endl;
    return 1;
  }
  return 0;
}
