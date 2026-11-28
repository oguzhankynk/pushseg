// Built-in mapped backend "ntb": PCIe NTB (non-transparent bridge) through
// the ntb_seg kernel module (https://github.com/oguzhankynk/ntb-lab).
//
// Links. An NTB link joins two nodes; ntb_seg gives each end a device with a
// local memory region that the peer writes through its memory window, a
// mapping of the peer's region, doorbells and a DMA engine. A node may have
// several links, one device per peer (a mesh); the backend uses all of them
// (`devices`, default /dev/ntb_seg*). Then ntb_seg must give every device the
// same local region (shared_local=1), so every peer writes into one memory.
//
// Processes. Up to `processes` (N, the same on all nodes) processes per node
// share the devices. The local region and each DMA staging buffer are cut
// into N equal partitions; a process claims the first free one with a lock
// file and uses only that. Partition p of a node with K links:
//
//   [0, 4 KiB)        header: magic, version and generation, owner, N, the
//                     partition size and K; the peer table (entry k: the node
//                     behind our link k, which we read from its header); and
//                     credit words credit[k][q], written by partition q of
//                     the node in entry k (how far it read our notices)
//   [4 KiB, 8 KiB)    directory: key, exported flag, offset, size and an
//                     allocation number per local segment (peers read it)
//   [8 KiB, ...)      K x N mailboxes: mailbox (k, j) holds 64 slots that
//                     partition j of the node in entry k fills with
//                     interrupts and connect/disconnect notices, then rings
//                     doorbell p on its link
//   [heap, end)       segment memory (from 16 KiB, page aligned)
//
// A writer finds a segment's owner by the link whose peer is the owner's
// node, then by scanning that peer's partition headers for its endpoint; it
// looks itself up in the owner's peer table for its mailbox and in its own
// for its credit word. ntb_seg gives every open file every event, so each
// process sees the doorbells; it reads only its own mailboxes.
//
// The data path is a plain store into the mapped window (or a DMA copy).
//
// Sessions. Every start picks a new generation. An import remembers the
// owner's generation and its link's generation; if either changes (the owner
// restarted, the link went down or bounced) the import is dead and notify()
// returns kDisconnected. A sender's notices to one owner partition form a
// session with its own session generation (from the sender's generation,
// the owner's and the link's); slots carry it and the credit word carries
// the session it counts for, so nothing from an older session is ever taken
// for current, and a new session shows as a restart of the mailbox. A link
// that goes down or bounces loses only the imports of the node behind it.
//
// Threads. The reader thread drains all mailboxes and publishes all credit
// first, then calls into the core, so a handler that notifies a peer cannot
// starve anyone of credit. No lock is held while waiting.
//
// Limits: N <= 16 and at most the number of doorbells; N > 1 needs an ntb_seg
// that gives every file every event; at most 8 links, one per peer node. Remote accesses by the
// backend are 8-byte loads and stores; the core's own writes use memcpy, so
// on a trapped MMIO window (qemu-ntb without fast-mw, ntbd) set
// dma_threshold = 0.

#include "pushseg/backend.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <string>
#include <sys/eventfd.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <thread>
#include <tuple>
#include <vector>

#include <fcntl.h>
#include <glob.h>
#include <poll.h>
#include <unistd.h>

#include "backends/posix_common.hpp"

namespace pushseg::backends {
namespace {

using backend::Endpoint;
using backend::MappedHost;
using backend::Options;
using backend::RemoteSegment;

// ---- ntb_seg ABI version 1 (ntb-lab include/uapi/linux/ntb_seg.h) --------

struct SegInfo {
  std::uint32_t abi_version;
  std::uint32_t flags;
  std::uint64_t local_size;
  std::uint64_t remote_size;
  std::uint64_t staging_size;
  std::uint32_t db_count;
  std::uint32_t link_gen;
};
struct SegDma {
  std::uint64_t src_off;
  std::uint64_t dst_off;
  std::uint64_t len;
};
struct SegEvent {
  std::uint32_t type;
  std::uint32_t link_gen;
  std::uint64_t value;
};
constexpr std::size_t kSegInfoBytes = 40;
constexpr std::size_t kSegDmaBytes = 24;
constexpr std::size_t kSegEventBytes = 16;
static_assert(sizeof(SegInfo) == kSegInfoBytes && sizeof(SegDma) == kSegDmaBytes &&
                  sizeof(SegEvent) == kSegEventBytes,
              "ntb_seg ABI");

constexpr std::uint32_t kAbiVersion = 1;
constexpr std::uint64_t kMmapLocal = 0x00000000;
constexpr std::uint64_t kMmapRemote = 0x20000000;
constexpr std::uint64_t kMmapStaging = 0x60000000;
constexpr std::uint32_t kLinkUp = 1U << 0U;
constexpr std::uint32_t kPeerReady = 1U << 1U;
constexpr std::uint32_t kHasDma = 1U << 2U;
constexpr std::uint32_t kSharedEvents = 1U << 3U;
constexpr std::uint32_t kSharedLocal = 1U << 4U;
constexpr char kIocType = 'N';
const unsigned long kIocInfo = _IOR(kIocType, 0x40, SegInfo);        // NOLINT
const unsigned long kIocRing = _IOW(kIocType, 0x41, std::uint64_t);  // NOLINT
const unsigned long kIocFlush = _IO(kIocType, 0x42);                 // NOLINT
const unsigned long kIocDmaWrite = _IOW(kIocType, 0x43, SegDma);     // NOLINT
const unsigned long kIocDmaWait = _IO(kIocType, 0x44);               // NOLINT

// ---- layout of the local region ------------------------------------------

constexpr std::uint64_t kMagic = 0x42544E4753555050ULL;  // "PUSGNTB" + version byte
constexpr std::uint32_t kVersion = 4;
constexpr std::size_t kMaxProcs = 16;
constexpr std::size_t kMaxLinks = 8;
constexpr std::size_t kWord = 8;
constexpr std::size_t kDirOff = 4096;
constexpr std::size_t kDirEntries = 128;
constexpr std::size_t kMboxOff = 8192;
constexpr std::size_t kSlots = 64;
constexpr std::size_t kMinHeapOff = 16384;
constexpr std::size_t kAlign = 4096;
constexpr std::size_t kDmaAlign = 64;
constexpr unsigned kHi = 32;  // upper half of a word
constexpr std::uint64_t kLo32 = 0xffffffffULL;

// Header words.
constexpr std::size_t kHdrMagic = 0 * kWord;    // kMagic
constexpr std::size_t kHdrGen = 1 * kWord;      // version << 32 | generation
constexpr std::size_t kHdrOwner = 2 * kWord;    // packed Endpoint (owner_word)
constexpr std::size_t kHdrProcs = 3 * kWord;    // N
constexpr std::size_t kHdrPart = 4 * kWord;     // partition size in bytes
constexpr std::size_t kHdrLinks = 5 * kWord;    // K
constexpr std::size_t kHdrPeers = 8 * kWord;    // [k]: node behind link k, plus 1 (0: unknown)
constexpr std::size_t kHdrCredit = 16 * kWord;  // [k][q]: our gen << 32 | read count

// Directory entry (4 words): key | exported << 32, offset, size, allocation number.
constexpr std::size_t kDirEntryBytes = 4 * kWord;
// Mailbox slot (4 words): seq, key | sender gen << 32, imm, packed type and sender.
constexpr std::size_t kSlotBytes = 4 * kWord;
constexpr std::size_t kMboxBytes = kSlots * kSlotBytes;

// Packing of the owner word and a slot's last word.
constexpr unsigned kNodeShift = 0;
constexpr unsigned kAppShift = 16;
constexpr unsigned kInstShift = 24;
constexpr unsigned kSlotSenderShift = 8;  // the slot's type is in the low byte
constexpr std::uint64_t kByte = 0xffU;
constexpr std::uint64_t kNodeMask = 0xffffU;

enum class SlotType : std::uint8_t { kInterrupt = 1, kConnect, kDisconnect };

std::uint64_t load64(const volatile std::uint8_t* base, std::size_t off) {
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-pro-bounds-pointer-arithmetic)
  return __atomic_load_n(reinterpret_cast<const volatile std::uint64_t*>(base + off),
                         __ATOMIC_ACQUIRE);
}

void store64(volatile std::uint8_t* base, std::size_t off, std::uint64_t v) {
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-pro-bounds-pointer-arithmetic)
  __atomic_store_n(reinterpret_cast<volatile std::uint64_t*>(base + off), v, __ATOMIC_RELEASE);
}

// Write-combined stores leave the CPU before later ones.
void sfence() {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_sfence();
#else
  __atomic_thread_fence(__ATOMIC_SEQ_CST);
#endif
}

std::uint64_t pack_peer(NodeId node, AppId app, InstId inst) {
  return (static_cast<std::uint64_t>(node) << kNodeShift) |
         (static_cast<std::uint64_t>(app) << kAppShift) |
         (static_cast<std::uint64_t>(inst) << kInstShift);
}

PeerId unpack_peer(std::uint64_t w) {
  return PeerId{static_cast<NodeId>((w >> kNodeShift) & kNodeMask),
                static_cast<AppId>((w >> kAppShift) & kByte),
                static_cast<InstId>((w >> kInstShift) & kByte)};
}

bool same_peer(const PeerId& a, const PeerId& b) {
  return a.node == b.node && a.app == b.app && a.inst == b.inst;
}

// Where the mailboxes end and segment memory begins, for K links and N processes.
std::size_t heap_offset(std::size_t links, std::size_t procs) {
  return std::max(kMinHeapOff,
                  (kMboxOff + links * procs * kMboxBytes + kAlign - 1) / kAlign * kAlign);
}

// Offset of credit[k][q] in a header.
std::size_t credit_off(std::size_t k, std::size_t q) {
  return kHdrCredit + (k * kMaxProcs + q) * kWord;
}

// Slot @seq of mailbox (@k, @j) in a partition of a node with @procs processes.
std::size_t slot_off(std::size_t procs, std::size_t k, std::size_t j, std::uint64_t seq) {
  return kMboxOff + (k * procs + j) * kMboxBytes + (seq % kSlots) * kSlotBytes;
}

// Index of @node in the peer table of the header at @hdr, or kMaxLinks.
std::size_t peer_index(const volatile std::uint8_t* hdr, NodeId node) {
  const std::uint64_t links = std::min<std::uint64_t>(load64(hdr, kHdrLinks), kMaxLinks);
  for (std::size_t k = 0; k < links; ++k) {
    if (load64(hdr, kHdrPeers + k * kWord) == static_cast<std::uint64_t>(node) + 1) {
      return k;
    }
  }
  return kMaxLinks;
}

// An imported segment.
struct Import {
  std::size_t link = 0;  // our link to the owner's node (and our peer table entry for it)
  std::size_t part = 0;  // the owner's partition
  std::size_t area = 0;  // our mailbox area at the owner: our index in its peer table
  std::size_t owner_procs = 1;
  std::uint32_t key = 0;
  std::uint32_t owner_gen = 0;  // the owner's generation when we imported
  std::uint32_t link_gen = 0;   // the link's generation then
  std::size_t off = 0;          // offset in the owner's partition
};

struct Importer {
  std::uint32_t key;
  PeerId peer;
  bool operator<(const Importer& o) const {
    return std::tie(key, peer.node, peer.app, peer.inst) <
           std::tie(o.key, o.peer.node, o.peer.app, o.peer.inst);
  }
};

// One notice taken from a mailbox, delivered after the credit is out.
struct Notice {
  SlotType type;
  std::uint32_t key;
  PeerId from;
  std::uint64_t imm;
};

class NtbBackend final : public backend::MappedBackend {
public:
  NtbBackend() = default;
  NtbBackend(const NtbBackend&) = delete;
  NtbBackend& operator=(const NtbBackend&) = delete;
  NtbBackend(NtbBackend&&) = delete;
  NtbBackend& operator=(NtbBackend&&) = delete;
  ~NtbBackend() override {
    shutdown();
  }

  Status start(const Endpoint& self, const Options& opts, MappedHost& host) override {
    self_ = self;
    host_ = &host;
    const long start_ms = posix::opt_long(opts, "start_timeout_ms", 30000);  // NOLINT
    irq_timeout_ms_ = posix::opt_long(opts, "interrupt_timeout_ms", 5000);   // NOLINT
    const long procs = posix::opt_long(opts, "processes", 1);
    if (procs < 1 || procs > static_cast<long>(kMaxProcs)) {
      return Status::kInvalidArgument;
    }
    procs_ = static_cast<std::size_t>(procs);
    const std::vector<std::string> devs = device_list(opts);
    if (devs.empty()) {
      return Status::kIoError;  // no ntb_seg device
    }
    if (devs.size() > kMaxLinks) {
      return Status::kInvalidArgument;
    }
    // a partition of our own: the first whose lock file is free
    const std::string& d0 = devs.front();
    const std::string lock =
        posix::opt(opts, "lock_dir", "/tmp") + "/pushseg.ntb." + d0.substr(d0.rfind('/') + 1) + ".";
    Status st = Status::kExists;
    for (part_ = 0; part_ < procs_; ++part_) {
      st = lock_.acquire(lock + std::to_string(part_) + ".lock");
      if (st != Status::kExists) {
        break;
      }
    }
    if (st != Status::kOk) {
      return st;  // kExists: all partitions are taken
    }
    for (const std::string& d : devs) {
      auto l = std::make_unique<Link>();
      l->fd = ::open(d.c_str(), O_RDWR | O_CLOEXEC | O_NONBLOCK);
      if (l->fd < 0) {
        shutdown();
        return Status::kIoError;
      }
      links_.push_back(std::move(l));
    }
    // The local region exists once one link has been up once; with several
    // links it is the same region behind every device.
    SegInfo info{};
    Link* first = nullptr;
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(start_ms);
    while (first == nullptr) {
      for (auto& l : links_) {
        if (!get_info(*l, info)) {
          shutdown();
          return Status::kIoError;
        }
        if (info.local_size != 0) {
          first = l.get();
          break;
        }
      }
      if (first == nullptr) {
        if (std::chrono::steady_clock::now() > end) {
          shutdown();
          return Status::kTimeout;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));  // NOLINT
      }
    }
    heap_off_ = heap_offset(links_.size(), procs_);
    const std::size_t lpart = info.local_size / procs_ / kAlign * kAlign;
    if (info.abi_version != kAbiVersion || lpart < heap_off_ + kAlign) {
      shutdown();
      return Status::kUnsupported;
    }
    for (auto& l : links_) {
      SegInfo li{};
      if (!get_info(*l, li) || (links_.size() > 1 && (li.flags & kSharedLocal) == 0) ||
          (procs_ > 1 && ((li.flags & kSharedEvents) == 0 || li.db_count < procs_))) {
        shutdown();
        return Status::kUnsupported;
      }
      l->ready = (li.flags & (kLinkUp | kPeerReady)) == (kLinkUp | kPeerReady);
      l->gen = li.link_gen;
    }
    void* p = ::mmap(nullptr,
                     info.local_size,
                     PROT_READ | PROT_WRITE,
                     MAP_SHARED,
                     first->fd,
                     static_cast<off_t>(kMmapLocal));
    if (p == MAP_FAILED) {
      shutdown();
      return Status::kIoError;
    }
    local_map_ = static_cast<std::uint8_t*>(p);
    local_map_size_ = info.local_size;
    local_ = local_map_ + part_ * lpart;  // NOLINT
    local_size_ = lpart;
    has_dma_ = true;
    for (auto& l : links_) {
      map_staging(*l);
      has_dma_ = has_dma_ && l->has_dma;
    }

    // A fresh partition: everything a previous process left is void.
    store64(local_, kHdrMagic, 0);
    std::memset(local_ + kHdrProcs, 0, heap_off_ - kHdrProcs);  // NOLINT
    gen_ = (static_cast<std::uint32_t>(std::time(nullptr)) ^
            (static_cast<std::uint32_t>(::getpid()) << kAppShift)) |
           1U;
    store64(local_, kHdrProcs, procs_);
    store64(local_, kHdrPart, local_size_);
    store64(local_, kHdrLinks, links_.size());
    store64(local_, kHdrOwner, pack_peer(self.node, self.app, self.inst));
    store64(local_, kHdrGen, (static_cast<std::uint64_t>(kVersion) << kHi) | gen_);
    store64(local_, kHdrMagic, kMagic);  // last: the header is complete
    free_.emplace(heap_off_, local_size_ - heap_off_);

    wake_fd_ = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (wake_fd_ < 0) {
      shutdown();
      return Status::kIoError;
    }
    reader_ = std::thread([this] { event_loop(); });
    return Status::kOk;
  }

  Status alloc_segment(std::uint32_t key, std::size_t size, void** base) override {
    std::lock_guard<std::mutex> lk(mu_);
    if (local_ == nullptr) {
      return Status::kIoError;
    }
    if (segs_.count(key) != 0) {
      return Status::kExists;
    }
    const std::size_t len = (size + kAlign - 1) / kAlign * kAlign;
    std::size_t slot = kDirEntries;
    for (std::size_t i = 0; i < kDirEntries && slot == kDirEntries; ++i) {
      if (load64(local_, dir_off(i) + 2 * kWord) == 0) {  // size 0: unused
        slot = i;
      }
    }
    std::size_t off = 0;
    for (auto it = free_.begin(); it != free_.end(); ++it) {  // first fit
      if (it->second >= len) {
        off = it->first;
        const std::size_t rest = it->second - len;
        free_.erase(it);
        if (rest != 0) {
          free_.emplace(off + len, rest);
        }
        break;
      }
    }
    if (off == 0 || slot == kDirEntries) {
      if (off != 0) {
        release_range(off, len);
      }
      return Status::kIoError;  // region or directory full
    }
    std::memset(local_ + off, 0, len);  // NOLINT
    // peers read entries without a lock: key word last, allocation number first
    store64(local_, dir_off(slot) + 3 * kWord, ++alloc_no_);
    store64(local_, dir_off(slot) + kWord, off);
    store64(local_, dir_off(slot) + 2 * kWord, size);
    store64(local_, dir_off(slot), key);  // not exported yet
    segs_[key] = Local{off, len, slot};
    *base = local_ + off;  // NOLINT
    return Status::kOk;
  }

  Status export_segment(std::uint32_t key) override {
    return set_exported(key, true) ? Status::kOk : Status::kNotFound;
  }

  void unexport_segment(std::uint32_t key) override {
    (void)set_exported(key, false);
  }

  void free_segment(std::uint32_t key) override {
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = segs_.find(key);
    if (it == segs_.end()) {
      return;
    }
    if (local_ != nullptr) {
      store64(local_, dir_off(it->second.slot), 0);  // new imports stop here
      store64(local_, dir_off(it->second.slot) + 2 * kWord, 0);
      if (has_importer_locked(key)) {
        // a peer may still write there: keep the memory until it lets go
        quarantine_.emplace(key, it->second);
      } else {
        release_range(it->second.off, it->second.len);
      }
    }
    segs_.erase(it);
  }

  Status import_segment(const Endpoint& remote, std::uint32_t key, RemoteSegment& out) override {
    // the link to the owner's node: the one whose peer table entry says so
    std::size_t li = link_to(remote.node);
    if (li == links_.size()) {
      learn_peers();  // the reader may not have looked yet
      li = link_to(remote.node);
      if (li == links_.size()) {
        return Status::kNotFound;  // no link to that node (yet)
      }
    }
    Link& l = *links_.at(li);
    // counted from the start: ensure_remote() must not replace the mapping
    // between reading it and handing out a pointer into it
    l.n_imports.fetch_add(1);
    const Status st = import_counted(li, remote, key, out);
    if (st != Status::kOk) {
      l.n_imports.fetch_sub(1);
    }
    return st;
  }

  void release_segment(RemoteSegment& seg) override {
    std::unique_ptr<Import> imp(static_cast<Import*>(seg.handle));
    if (imp == nullptr) {
      return;
    }
    (void)send(*imp, SlotType::kDisconnect, 0);  // fails at once if the owner is gone
    links_.at(imp->link)->n_imports.fetch_sub(1);
    seg = RemoteSegment{};
  }

  Status flush(const RemoteSegment& seg) override {
    store_barrier(seg);
    const int fd = links_.at(static_cast<const Import*>(seg.handle)->link)->fd;
    return ::ioctl(fd, kIocFlush) == 0 ? Status::kOk : Status::kDisconnected;  // NOLINT
  }

  Status interrupt(const RemoteSegment& seg, std::uint64_t imm) override {
    return send(*static_cast<const Import*>(seg.handle), SlotType::kInterrupt, imm);
  }

  [[nodiscard]] bool has_dma() const override {
    return has_dma_;
  }

  Status dma_write(const RemoteSegment& seg,
                   std::uint64_t off,
                   const void* src,
                   std::size_t len) override {
    const auto* imp = static_cast<const Import*>(seg.handle);
    Link& l = *links_.at(imp->link);
    const auto* s = static_cast<const std::uint8_t*>(src);
    {
      std::shared_lock<std::shared_mutex> mlk(map_mu_);
      if (!session_alive(*imp)) {
        return Status::kDisconnected;  // never into whatever is behind the link now
      }
    }
    std::lock_guard<std::mutex> lk(l.dma_mu);
    if (l.staging_map == nullptr) {
      return Status::kDisconnected;
    }
    const std::uint64_t dst0 = imp->part * l.rpart_size + imp->off + off;
    std::uint64_t done = 0;
    while (len != 0) {
      const std::size_t n = std::min(len, l.staging_size);
      if (l.staging_pos + n > l.staging_size) {  // staging full: let it drain
        if (::ioctl(l.fd, kIocDmaWait) != 0) {   // NOLINT
          return Status::kDisconnected;
        }
        l.staging_pos = 0;
      }
      std::memcpy(l.staging_map + l.staging_base + l.staging_pos, s, n);  // NOLINT
      SegDma d{l.staging_base + l.staging_pos, dst0 + done, n};
      if (::ioctl(l.fd, kIocDmaWrite, &d) != 0) {  // NOLINT
        return errno == EINVAL ? Status::kOutOfRange : Status::kDisconnected;
      }
      l.staging_pos = (l.staging_pos + n + kDmaAlign - 1) / kDmaAlign * kDmaAlign;
      s += n;  // NOLINT
      done += n;
      len -= n;
    }
    return Status::kOk;
  }

  Status dma_wait(const RemoteSegment& seg) override {
    Link& l = *links_.at(static_cast<const Import*>(seg.handle)->link);
    std::lock_guard<std::mutex> lk(l.dma_mu);
    l.staging_pos = 0;
    return ::ioctl(l.fd, kIocDmaWait) == 0 ? Status::kOk : Status::kDisconnected;  // NOLINT
  }

  void stop() override {
    shutdown();
  }

private:
  struct Local {
    std::size_t off = 0;
    std::size_t len = 0;
    std::size_t slot = 0;
  };

  // Our notices into the mailbox of one partition at the other end of a link.
  struct Tx {
    std::mutex mu;
    std::uint64_t seq = 0;
    std::uint64_t session = 0;
    std::uint32_t sgen = 0;  // session generation: in our slots and our credit word
  };

  // One NTB link: an ntb_seg device and what we keep about the other end.
  struct Link {
    int fd = -1;
    bool dead = false;      // reader only: the device went away
    bool ready = false;     // reader only: link up and peer ready, as last seen
    std::uint32_t gen = 0;  // reader only: the link generation then

    // the peer's region (under map_mu_)
    volatile std::uint8_t* remote = nullptr;
    std::size_t remote_size = 0;
    std::size_t rpart_size = 0;
    std::atomic<long> n_imports{0};  // imports holding pointers into it

    std::array<Tx, kMaxProcs> tx;

    std::mutex dma_mu;  // our part of the staging buffer
    std::uint8_t* staging_map = nullptr;
    std::size_t staging_map_size = 0;
    std::size_t staging_base = 0;
    std::size_t staging_size = 0;
    std::size_t staging_pos = 0;
    bool has_dma = false;
  };

  // A mailbox we read: (link k, sender partition j).
  struct Rx {
    std::uint64_t seq = 0;
    std::uint32_t gen = 0;       // generation of the sender we are reading
    std::uint64_t credited = 0;  // the read count the sender has been told
    PeerId peer{};               // who sent the last notice
    bool has_peer = false;
  };

  static std::size_t dir_off(std::size_t i) {
    return kDirOff + i * kDirEntryBytes;
  }

  // `device` names one device; otherwise `devices`: a glob pattern or a list
  // separated by spaces or commas (default: every ntb_seg device), sorted.
  static std::vector<std::string> device_list(const Options& opts) {
    const std::string one = posix::opt(opts, "device", "");
    if (!one.empty()) {
      return {one};
    }
    std::string spec = posix::opt(opts, "devices", "/dev/ntb_seg*");
    std::replace(spec.begin(), spec.end(), ',', ' ');
    std::vector<std::string> out;
    std::size_t pos = 0;
    while (pos < spec.size()) {
      const std::size_t e = std::min(spec.find(' ', pos), spec.size());
      const std::string pat = spec.substr(pos, e - pos);
      pos = e + 1;
      if (pat.empty()) {
        continue;
      }
      glob_t g{};
      if (::glob(pat.c_str(), 0, nullptr, &g) == 0) {
        for (std::size_t i = 0; i < g.gl_pathc; ++i) {
          out.emplace_back(
              g.gl_pathv[i]);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        }
      }
      ::globfree(&g);
    }
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
  }

  static bool get_info(const Link& l, SegInfo& info) {
    return ::ioctl(l.fd, kIocInfo, &info) == 0;  // NOLINT
  }

  void map_staging(Link& l) const {
    SegInfo info{};
    if (!get_info(l, info) || info.staging_size == 0) {
      return;
    }
    void* p = ::mmap(nullptr,
                     info.staging_size,
                     PROT_READ | PROT_WRITE,
                     MAP_SHARED,
                     l.fd,
                     static_cast<off_t>(kMmapStaging));
    if (p == MAP_FAILED) {
      return;
    }
    l.staging_map = static_cast<std::uint8_t*>(p);
    l.staging_map_size = info.staging_size;
    l.staging_size = info.staging_size / procs_ / kDmaAlign * kDmaAlign;
    l.staging_base = part_ * l.staging_size;
    l.has_dma = (info.flags & kHasDma) != 0 && l.staging_size != 0;
  }

  // Under map_mu_: partition @q of the peer's region on link @l.
  static volatile std::uint8_t* rpart(const Link& l, std::size_t q) {
    return l.remote + q * l.rpart_size;  // NOLINT
  }

  // Our link to @node: the entry of our peer table that names it.
  std::size_t link_to(NodeId node) {
    std::lock_guard<std::mutex> lk(learn_mu_);
    const std::size_t k = local_ == nullptr ? kMaxLinks : peer_index(local_, node);
    return k < links_.size() ? k : links_.size();
  }

  // Fills our peer table: the node behind each link that is up, read from
  // any partition header of the peer's region.
  void learn_peers() {
    std::lock_guard<std::mutex> lk(learn_mu_);
    if (local_ == nullptr) {
      return;
    }
    for (std::size_t k = 0; k < links_.size(); ++k) {
      if (load64(local_, kHdrPeers + k * kWord) != 0) {
        continue;
      }
      Link& l = *links_.at(k);
      SegInfo info{};
      if (!get_info(l, info) || (info.flags & kPeerReady) == 0 || !ensure_remote(l, info)) {
        continue;
      }
      std::shared_lock<std::shared_mutex> mlk(map_mu_);
      for (std::size_t q = 0; q < procs_; ++q) {
        if (load64(rpart(l, q), kHdrMagic) == kMagic) {
          const PeerId who = unpack_peer(load64(rpart(l, q), kHdrOwner));
          store64(local_, kHdrPeers + k * kWord, static_cast<std::uint64_t>(who.node) + 1);
          break;
        }
      }
    }
  }

  // Maps the peer's region on @l. A mapping in use by an import is never
  // replaced (the core holds pointers into it); a different size waits.
  bool ensure_remote(Link& l, const SegInfo& info) {
    if (info.remote_size / procs_ < kMinHeapOff + kAlign) {
      return false;
    }
    {
      std::shared_lock<std::shared_mutex> lk(map_mu_);
      if (l.remote != nullptr && (l.remote_size == info.remote_size || l.n_imports.load() != 0)) {
        return true;
      }
    }
    std::unique_lock<std::shared_mutex> lk(map_mu_);
    if (l.remote != nullptr && (l.remote_size == info.remote_size || l.n_imports.load() != 0)) {
      return true;  // (an import in progress counts: it may hold a pointer already)
    }
    if (l.remote != nullptr) {
      ::munmap(const_cast<std::uint8_t*>(l.remote), l.remote_size);  // NOLINT
    }
    void* p = ::mmap(nullptr,
                     info.remote_size,
                     PROT_READ | PROT_WRITE,
                     MAP_SHARED,
                     l.fd,
                     static_cast<off_t>(kMmapRemote));
    l.remote = p == MAP_FAILED ? nullptr : static_cast<volatile std::uint8_t*>(p);
    l.remote_size = l.remote == nullptr ? 0 : info.remote_size;
    l.rpart_size = l.remote_size / procs_ / kAlign * kAlign;
    return l.remote != nullptr;
  }

  Status import_counted(std::size_t li,
                        const Endpoint& remote,
                        std::uint32_t key,
                        RemoteSegment& out) {
    Link& l = *links_.at(li);
    SegInfo info{};
    if (!get_info(l, info) || (info.flags & kPeerReady) == 0 || !ensure_remote(l, info)) {
      return Status::kNotFound;  // peer not loaded or not ready yet
    }
    auto imp = std::make_unique<Import>();
    std::uint64_t size = 0;
    {
      std::shared_lock<std::shared_mutex> lk(map_mu_);
      const std::uint64_t owner = pack_peer(remote.node, remote.app, remote.inst);
      std::size_t q = 0;
      for (; q < procs_; ++q) {
        if (load64(rpart(l, q), kHdrMagic) == kMagic && load64(rpart(l, q), kHdrOwner) == owner) {
          break;
        }
      }
      if (q == procs_) {
        return Status::kNotFound;  // the owner has not started (yet)
      }
      volatile std::uint8_t* hdr = rpart(l, q);
      const std::uint64_t genw = load64(hdr, kHdrGen);
      const std::uint64_t links = load64(hdr, kHdrLinks);
      if ((genw >> kHi) != kVersion || load64(hdr, kHdrProcs) != procs_ ||
          load64(hdr, kHdrPart) != l.rpart_size || links == 0 || links > kMaxLinks) {
        return Status::kProtocolError;  // another layout: "processes" or seg_size differ
      }
      const std::size_t area = peer_index(hdr, self_.node);
      if (area == kMaxLinks) {
        return Status::kNotFound;  // the owner does not know us yet
      }
      const std::size_t heap = heap_offset(links, procs_);
      std::size_t i = 0;
      for (; i < kDirEntries; ++i) {
        const std::uint64_t w0 = load64(hdr, dir_off(i));
        if ((w0 & kLo32) != key || (w0 >> kHi) == 0) {
          continue;
        }
        const std::uint64_t no = load64(hdr, dir_off(i) + 3 * kWord);
        const std::uint64_t off = load64(hdr, dir_off(i) + kWord);
        size = load64(hdr, dir_off(i) + 2 * kWord);
        // the owner may have freed and reused the entry meanwhile
        if (load64(hdr, dir_off(i)) != w0 || load64(hdr, dir_off(i) + 3 * kWord) != no) {
          return Status::kNotFound;
        }
        if (off < heap || size == 0 || off > l.rpart_size || size > l.rpart_size - off) {
          return Status::kProtocolError;
        }
        imp->off = off;
        break;
      }
      if (i == kDirEntries) {
        return Status::kNotFound;
      }
      imp->link = li;
      imp->part = q;
      imp->area = area;
      imp->key = key;
      imp->owner_gen = static_cast<std::uint32_t>(genw & kLo32);
      imp->link_gen = info.link_gen;
      out.base = hdr + imp->off;  // NOLINT
    }
    // the owner must know we write there, before we do (see free_segment)
    if (send(*imp, SlotType::kConnect, 0) != Status::kOk) {
      out = RemoteSegment{};
      return Status::kNotFound;
    }
    out.size = size;
    out.handle = imp.release();
    return Status::kOk;
  }

  // Under map_mu_ (shared). Is the owner of @imp still the one we imported from?
  bool session_alive(const Import& imp) const {
    const Link& l = *links_.at(imp.link);
    SegInfo info{};
    return l.remote != nullptr && get_info(l, info) && (info.flags & kPeerReady) != 0 &&
           info.link_gen == imp.link_gen && load64(rpart(l, imp.part), kHdrMagic) == kMagic &&
           (load64(rpart(l, imp.part), kHdrGen) & kLo32) == imp.owner_gen;
  }

  // How many of our notices to partition @q behind link @k the owner has not
  // read yet. The credit word may be from an older session: "nothing read".
  std::uint64_t unread(std::size_t k, std::size_t q, const Tx& t) const {
    const std::uint64_t c = load64(local_, credit_off(k, q));
    const std::uint64_t read = (c >> kHi) == t.sgen ? (c & kLo32) : 0;
    return static_cast<std::uint32_t>(static_cast<std::uint32_t>(t.seq) - read);
  }

  // One slot in our mailbox at the owner, then the owner's doorbell. Waits
  // (unlocked for everyone but other senders to that partition) while the
  // mailbox is full: notices are never dropped.
  Status send(const Import& imp, SlotType type, std::uint64_t imm) {
    Link& l = *links_.at(imp.link);
    const std::size_t q = imp.part;
    Tx& t = l.tx.at(q);
    std::lock_guard<std::mutex> tx(t.mu);
    const std::uint64_t session = (static_cast<std::uint64_t>(imp.owner_gen) << kHi) | imp.link_gen;
    if (local_ == nullptr) {
      return Status::kDisconnected;
    }
    // the owner credits us in our header at its entry in our peer table,
    // which is our link to it (link_to() picked the first entry naming it)
    const std::size_t k = imp.link;
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(irq_timeout_ms_);
    while (true) {
      {
        std::shared_lock<std::shared_mutex> lk(map_mu_);
        if (!session_alive(imp)) {
          return Status::kDisconnected;  // and leaves the live session's state alone
        }
        if (session != t.session) {  // a new owner or a new link: a new session
          t.session = session;
          t.seq = 0;
          t.sgen = session_gen(session);
          store64(local_, credit_off(k, q), static_cast<std::uint64_t>(t.sgen) << kHi);
        }
        if (unread(k, q, t) < kSlots) {
          volatile std::uint8_t* owner = rpart(l, q);
          const std::size_t o = slot_off(procs_, imp.area, part_, t.seq);
          store64(owner, o + kWord, imp.key | (static_cast<std::uint64_t>(t.sgen) << kHi));
          store64(owner, o + 2 * kWord, imm);
          store64(owner,
                  o + 3 * kWord,
                  static_cast<std::uint64_t>(type) |
                      (pack_peer(self_.node, self_.app, self_.inst) << kSlotSenderShift));
          sfence();
          store64(owner, o, ++t.seq);  // the slot is valid from here
          break;
        }
      }
      if (std::chrono::steady_clock::now() > end) {
        return Status::kDisconnected;
      }
      std::this_thread::sleep_for(std::chrono::microseconds(100));  // NOLINT
    }
    const std::uint64_t bell = 1ULL << q;
    return ::ioctl(l.fd, kIocRing, &bell) == 0 ? Status::kOk : Status::kDisconnected;  // NOLINT
  }

  // A session generation for our notices in @session (owner generation and
  // link generation): never 0, and different for every session of ours.
  std::uint32_t session_gen(std::uint64_t session) const {
    std::uint32_t h = gen_;
    for (const std::uint32_t w :
         {static_cast<std::uint32_t>(session), static_cast<std::uint32_t>(session >> kHi)}) {
      h = (h ^ w) * 0x9E3779B1U;  // NOLINT(readability-magic-numbers)
      h ^= h >> 16U;              // NOLINT(readability-magic-numbers)
    }
    return h | 1U;
  }

  bool set_exported(std::uint32_t key, bool on) {
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = segs_.find(key);
    if (it == segs_.end() || local_ == nullptr) {
      return false;
    }
    store64(local_, dir_off(it->second.slot), key | (static_cast<std::uint64_t>(on) << kHi));
    return true;
  }

  // Under mu_.
  bool has_importer_locked(std::uint32_t key) const {
    const auto it = importers_.lower_bound(Importer{key, PeerId{}});
    return it != importers_.end() && it->key == key;
  }

  // Under mu_: return [off, off + len) to the free list, merging neighbours.
  void release_range(std::size_t off, std::size_t len) {
    auto next = free_.lower_bound(off);
    if (next != free_.end() && off + len == next->first) {
      len += next->second;
      next = free_.erase(next);
    }
    if (next != free_.begin()) {
      auto prev = std::prev(next);
      if (prev->first + prev->second == off) {
        prev->second += len;
        return;
      }
    }
    free_.emplace(off, len);
  }

  Rx& rx(std::size_t k, std::size_t j) {
    return rx_.at(k * kMaxProcs + j);
  }

  // Reader thread: take the notices waiting in mailbox (@k, @j), in order. A
  // sender that restarted begins again at slot 0 with a new generation.
  void take_notices(std::size_t k, std::size_t j, std::vector<Notice>& out, bool& restarted) {
    Rx& x = rx(k, j);
    while (true) {
      const std::size_t o = slot_off(procs_, k, j, x.seq);
      const std::uint64_t seq = load64(local_, o);
      const std::uint64_t w1 = load64(local_, o + kWord);
      const auto g = static_cast<std::uint32_t>(w1 >> kHi);
      if (seq == x.seq + 1 && g != 0 && (x.gen == 0 || g == x.gen)) {
        const std::uint64_t imm = load64(local_, o + 2 * kWord);
        const std::uint64_t w3 = load64(local_, o + 3 * kWord);
        out.push_back(Notice{static_cast<SlotType>(w3 & kByte),
                             static_cast<std::uint32_t>(w1 & kLo32),
                             unpack_peer(w3 >> kSlotSenderShift),
                             imm});
        x.gen = g;
        ++x.seq;
        continue;
      }
      const std::size_t o0 = slot_off(procs_, k, j, 0);
      const std::uint64_t s0 = load64(local_, o0);
      const auto g0 = static_cast<std::uint32_t>(load64(local_, o0 + kWord) >> kHi);
      if (s0 == 1 && g0 != 0 && g0 != x.gen) {
        restarted = restarted || x.gen != 0;
        x.seq = 0;
        x.gen = g0;
        continue;
      }
      return;
    }
  }

  // Reader thread: credit for mailbox (@k, @j) into the sender's header, at
  // our entry in its peer table. False if it could not be written now.
  bool give_credit(std::size_t k, std::size_t j, const Rx& x) {
    Link& l = *links_.at(k);
    SegInfo info{};
    if (get_info(l, info) && (info.flags & kPeerReady) != 0) {
      (void)ensure_remote(l, info);
    }
    std::shared_lock<std::shared_mutex> lk(map_mu_);
    if (l.remote == nullptr) {
      return false;
    }
    volatile std::uint8_t* hdr = rpart(l, j);
    if (load64(hdr, kHdrMagic) != kMagic) {
      return true;  // that sender is gone; its successor starts from zero
    }
    const std::size_t me = peer_index(hdr, self_.node);
    if (me == kMaxLinks) {
      return false;
    }
    store64(
        hdr, credit_off(me, part_), (static_cast<std::uint64_t>(x.gen) << kHi) | (x.seq & kLo32));
    sfence();
    return true;
  }

  // Reader thread: take what every mailbox holds and publish all credit
  // first, then call into the core, mailbox by mailbox, in order.
  void drain_mailboxes() {
    struct Taken {
      std::size_t k;
      std::size_t j;
      bool restarted;
      PeerId before;  // the sender this mailbox had, if any
      bool had_peer;
      std::vector<Notice> notices;
    };
    std::vector<Taken> taken;
    // a handler may stop the backend (shutdown() from this thread, even from
    // inside check_link()): then stop at once, the region is gone
    for (std::size_t k = 0; k < links_.size() && !stopped(); ++k) {
      check_link(k);  // a bounce must count before the new session's notices
      for (std::size_t j = 0; j < procs_ && !stopped(); ++j) {
        Rx& x = rx(k, j);
        Taken t{k, j, false, x.peer, x.has_peer, {}};
        take_notices(k, j, t.notices, t.restarted);
        if (t.restarted) {
          x.credited = ~0ULL;  // a new session: tell it even "nothing read yet"
        }
        if (x.gen != 0 && x.seq != x.credited && give_credit(k, j, x)) {
          x.credited = x.seq;
        }
        if (t.restarted || !t.notices.empty()) {
          taken.push_back(std::move(t));
        }
      }
    }
    for (Taken& t : taken) {
      if (stopped()) {
        return;
      }
      Rx& x = rx(t.k, t.j);
      if (t.restarted && t.had_peer) {
        lose_importers(&t.before, nullptr);  // the old session's imports are dead
      }
      for (const Notice& n : t.notices) {
        if (stopped()) {
          return;
        }
        moved_from_other_mailbox(t.k * kMaxProcs + t.j, n.from);
        x.peer = n.from;
        x.has_peer = true;
        deliver(n);
      }
    }
  }

  bool stopped() const {
    return stopping_.load(std::memory_order_acquire);
  }

  // Reader thread: an endpoint lives in one partition of one node at a time.
  // If @who now writes from mailbox @m but used another one before, its old
  // process died and it came back elsewhere: its old imports are gone.
  void moved_from_other_mailbox(std::size_t m, const PeerId& who) {
    for (std::size_t i = 0; i < rx_.size(); ++i) {
      Rx& o = rx_.at(i);
      if (i != m && o.has_peer && same_peer(o.peer, who)) {
        o.has_peer = false;
        lose_importers(&who, nullptr);
      }
    }
  }

  void deliver(const Notice& n) {
    switch (n.type) {
      case SlotType::kInterrupt:
        host_->on_interrupt(n.key, n.from, n.imm);
        break;
      case SlotType::kConnect: {
        std::lock_guard<std::mutex> lk(mu_);
        importers_.insert(Importer{n.key, n.from});
      }
        host_->on_peer_connect(n.key, n.from);
        break;
      case SlotType::kDisconnect: {
        std::lock_guard<std::mutex> lk(mu_);
        importers_.erase(Importer{n.key, n.from});
        release_quarantine_locked(n.key);
      }
        host_->on_peer_disconnect(n.key, n.from, false);
        break;
      default:
        break;  // unknown: a newer peer
    }
  }

  // Under mu_: a freed segment's memory goes back once nobody imports it.
  void release_quarantine_locked(std::uint32_t key) {
    if (has_importer_locked(key)) {
      return;
    }
    const auto range = quarantine_.equal_range(key);
    for (auto q = range.first; q != range.second; ++q) {
      release_range(q->second.off, q->second.len);
    }
    quarantine_.erase(range.first, range.second);
  }

  // Reader thread: the imports of one process (@who) or of every process of
  // one node (@node) went away.
  void lose_importers(const PeerId* who, const NodeId* node) {
    std::set<Importer> lost;
    {
      std::lock_guard<std::mutex> lk(mu_);
      for (auto it = importers_.begin(); it != importers_.end();) {
        if ((who != nullptr && same_peer(it->peer, *who)) ||
            (node != nullptr && it->peer.node == *node)) {
          lost.insert(*it);
          it = importers_.erase(it);
        } else {
          ++it;
        }
      }
      for (auto q = quarantine_.begin(); q != quarantine_.end();) {
        if (!has_importer_locked(q->first)) {
          release_range(q->second.off, q->second.len);
          q = quarantine_.erase(q);
        } else {
          ++q;
        }
      }
    }
    for (const Importer& i : lost) {
      host_->on_peer_disconnect(i.key, i.peer, true);
    }
  }

  // Reader thread: link @k went down or bounced. The node behind it loses its
  // imports; the other links are not affected. Mailboxes are left alone: a
  // sender's next session there starts at slot 0 with a new session
  // generation, which take_notices() sees as a restart.
  void link_lost(std::size_t k) {
    const std::uint64_t v = load64(local_, kHdrPeers + k * kWord);
    if (v != 0) {
      const auto node = static_cast<NodeId>(v - 1);
      lose_importers(nullptr, &node);
    }
    if (stopped()) {
      return;  // a handler stopped the backend: the region is gone
    }
    // what the old sessions left unread is dead: skip it, so that a late
    // Connect cannot bring back an importer we just dropped
    for (std::size_t j = 0; j < procs_; ++j) {
      Rx& x = rx(k, j);
      while (x.gen != 0) {
        const std::size_t o = slot_off(procs_, k, j, x.seq);
        if (load64(local_, o) != x.seq + 1 ||
            static_cast<std::uint32_t>(load64(local_, o + kWord) >> kHi) != x.gen) {
          break;
        }
        ++x.seq;
      }
    }
    std::lock_guard<std::mutex> lk(learn_mu_);
    store64(local_, kHdrPeers + k * kWord, 0);  // learnt again when it comes back
  }

  // Reader thread: has link @k gone down, or down and up again (two changes
  // the events may report as one), since we last looked? ntb_seg counts
  // link_gen on both ends of a link for every change of link or peer
  // readiness, so both ends see the same changes.
  void check_link(std::size_t k) {
    Link& l = *links_.at(k);
    SegInfo info{};
    if (l.dead || !get_info(l, info)) {
      return;
    }
    const bool now = (info.flags & (kLinkUp | kPeerReady)) == (kLinkUp | kPeerReady);
    if (l.ready && (!now || info.link_gen != l.gen)) {
      link_lost(k);
      if (stopped()) {
        return;
      }
    }
    l.ready = now;
    l.gen = info.link_gen;
  }

  void event_loop() {
    std::vector<pollfd> fds(links_.size() + 1);
    while (!stopped()) {
      for (std::size_t k = 0; k < links_.size(); ++k) {
        fds.at(k) = pollfd{links_.at(k)->dead ? -1 : links_.at(k)->fd, POLLIN, 0};
      }
      fds.back() = pollfd{wake_fd_, POLLIN, 0};
      if (::poll(fds.data(), fds.size(), 200) < 0 && errno != EINTR) {  // NOLINT
        return;
      }
      if (stopped()) {
        return;
      }
      for (std::size_t k = 0; k < links_.size() && !stopped(); ++k) {
        Link& l = *links_.at(k);
        if (l.dead) {
          continue;
        }
        if ((fds.at(k).revents & (POLLHUP | POLLERR)) != 0) {
          l.dead = true;  // the NTB device is gone
          link_lost(k);
          continue;
        }
        // events only wake us: link state comes from check_link(), and
        // doorbells (merged ones too) from draining the mailboxes
        SegEvent ev{};
        ssize_t n = 0;
        while ((n = ::read(l.fd, &ev, sizeof(ev))) == static_cast<ssize_t>(sizeof(ev))) {
        }
        if (n == 0) {
          l.dead = true;  // device removed
          link_lost(k);
          continue;
        }
        check_link(k);
      }
      if (stopped()) {
        return;
      }
      learn_peers();
      drain_mailboxes();
    }
  }

  void shutdown() {
    if (stopping_.exchange(true)) {
      return;
    }
    if (wake_fd_ >= 0) {
      const std::uint64_t one = 1;
      (void)!::write(wake_fd_, &one, sizeof(one));
    }
    if (reader_.joinable()) {
      if (reader_.get_id() == std::this_thread::get_id()) {
        reader_.detach();  // a handler stopped the context: we are the reader
      } else {
        reader_.join();
      }
    }
    std::vector<std::unique_lock<std::mutex>> held;
    for (auto& l : links_) {
      for (Tx& t : l->tx) {
        held.emplace_back(t.mu);  // cppcheck-suppress useStlAlgorithm
      }
    }
    for (auto& l : links_) {
      held.emplace_back(l->dma_mu);  // cppcheck-suppress useStlAlgorithm
    }
    std::scoped_lock lk(mu_, learn_mu_);
    std::unique_lock<std::shared_mutex> mlk(map_mu_);
    if (local_ != nullptr) {
      store64(local_, kHdrMagic, 0);  // peers' next import or notify fails
      local_ = nullptr;
    }
    if (local_map_ != nullptr) {
      ::munmap(local_map_, local_map_size_);
      local_map_ = nullptr;
    }
    for (auto& l : links_) {
      if (l->remote != nullptr) {
        ::munmap(const_cast<std::uint8_t*>(l->remote), l->remote_size);  // NOLINT
        l->remote = nullptr;
      }
      if (l->staging_map != nullptr) {
        ::munmap(l->staging_map, l->staging_map_size);
        l->staging_map = nullptr;
      }
      if (l->fd >= 0) {
        ::close(l->fd);
        l->fd = -1;
      }
    }
    if (wake_fd_ >= 0) {
      ::close(wake_fd_);
      wake_fd_ = -1;
    }
    lock_.release();
  }

  Endpoint self_;
  MappedHost* host_ = nullptr;
  posix::IdentityLock lock_;
  int wake_fd_ = -1;
  long irq_timeout_ms_ = 5000;  // NOLINT
  std::uint32_t gen_ = 0;
  std::atomic<bool> stopping_{false};
  std::thread reader_;

  std::size_t procs_ = 1;  // partitions per node (N)
  std::size_t part_ = 0;   // ours
  std::size_t heap_off_ = kMinHeapOff;
  std::vector<std::unique_ptr<Link>> links_;  // fixed after start()
  bool has_dma_ = false;                      // every link has DMA

  // Lock order: a Tx::mu, then map_mu_; learn_mu_ before map_mu_; mu_ and a
  // Link::dma_mu are taken alone.
  std::mutex mu_;                      // local segments, directory, importers
  std::mutex learn_mu_;                // our peer table
  std::uint8_t* local_map_ = nullptr;  // the whole local region
  std::size_t local_map_size_ = 0;
  std::uint8_t* local_ = nullptr;  // our partition of it
  std::size_t local_size_ = 0;
  std::map<std::uint32_t, Local> segs_;
  std::multimap<std::uint32_t, Local> quarantine_;  // freed, but still imported
  std::map<std::size_t, std::size_t> free_;         // offset -> length
  std::set<Importer> importers_;
  std::uint64_t alloc_no_ = 0;

  std::shared_mutex map_mu_;  // the peers' region mappings

  std::array<Rx, kMaxLinks * kMaxProcs> rx_{};  // reader thread only
};

}  // namespace

std::unique_ptr<backend::MappedBackend> make_ntb_backend() {
  return std::make_unique<NtbBackend>();
}

}  // namespace pushseg::backends
