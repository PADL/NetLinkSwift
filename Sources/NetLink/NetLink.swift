//
// Copyright (c) 2024 PADL Software Pty Ltd
//
// Licensed under the Apache License, Version 2.0 (the License);
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an 'AS IS' BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

import AsyncAlgorithms
import AsyncExtensions
import CLinuxSockAddr
import CNetLink
import Dispatch
import Glibc
import SocketAddress
import Synchronization
import SystemPackage

public protocol NLObjectConstructible: Sendable {
  init(object: NLObject) throws
}

public typealias NLData = [UInt8]

public typealias NLObjectConstructor = (_: NLObject) throws -> NLObjectConstructible

extension NLData {
  init?(data: OpaquePointer?) {
    guard let data else { return nil }
    var buffer: UnsafeBufferPointer<UInt8>!
    let size = nl_data_get_size(data)
    nl_data_get(data).withMemoryRebound(to: UInt8.self, capacity: size) {
      buffer = UnsafeBufferPointer<UInt8>(start: $0, count: size)
    }
    self = Array(buffer)
  }

  var nl_data: OpaquePointer {
    withUnsafeBytes {
      nl_data_alloc($0.baseAddress, $0.count)
    }
  }
}

public final class NLObject: @unchecked
Sendable, Equatable, Hashable, CustomStringConvertible {
  public static func == (_ lhs: NLObject, _ rhs: NLObject) -> Bool {
    nl_object_identical(lhs._obj, rhs._obj) != 0
  }

  let _obj: OpaquePointer
  let _constructFromObject: NLObjectConstructor?

  fileprivate func construct() throws -> NLObjectConstructible {
    guard let _constructFromObject else {
      debugPrint("NLObject: no constructor registered")
      throw NLError.invalidArgument
    }
    return try _constructFromObject(self)
  }

  convenience init(msg: OpaquePointer, constructFromObject: NLObjectConstructor? = nil) throws {
    var obj: OpaquePointer!

    try withUnsafeMutablePointer(to: &obj) { objRef in
      _ = try throwingNLError {
        nl_msg_parse(msg, { obj, objRef in
          let ptr = objRef!
            .withMemoryRebound(
              to: OpaquePointer?.self,
              capacity: 1
            ) { $0 }
          if let existing = ptr.pointee {
            nl_object_put(existing)
          }
          nl_object_get(obj)
          ptr.pointee = obj
        }, objRef)
      }
    }

    guard obj != nil else {
      throw NLError.invalidArgument
    }

    self.init(obj: obj, constructFromObject: constructFromObject)
    nl_object_put(obj)
  }

  public init(obj: OpaquePointer, constructFromObject: NLObjectConstructor? = nil) {
    nl_object_get(obj)
    _obj = obj
    _constructFromObject = constructFromObject
  }

  public init(consumingObj obj: OpaquePointer, constructFromObject: NLObjectConstructor? = nil) {
    _obj = obj
    _constructFromObject = constructFromObject
  }

  deinit {
    nl_object_put(_obj)
  }

  public var description: String {
    var buffer = [CChar](repeating: 0, count: 1024)
    buffer.withUnsafeMutableBufferPointer {
      nl_object_dump_buf(_obj, $0.baseAddress!, $0.count)
    }
    return String(cString: buffer)
  }

  public var isMarked: Bool {
    get {
      nl_object_is_marked(_obj) != 0
    }
    set {
      newValue ? nl_object_mark(_obj) : nl_object_unmark(_obj)
    }
  }

  public func hash(into hasher: inout Hasher) {
    var hashkey: UInt32 = 0
    nl_object_keygen(_obj, &hashkey, UInt32(MemoryLayout<UInt32>.size))
    hasher.combine(hashkey)
  }

  public var typeString: String {
    String(cString: nl_object_get_type(_obj))
  }

  public var messageType: Int {
    Int(nl_object_get_msgtype(_obj))
  }

  public var isAttributeMask: UInt32 {
    nl_object_get_id_attrs(_obj)
  }
}

private func NLSocket_CB_VALID(
  _ msg: OpaquePointer!,
  _ arg: UnsafeMutableRawPointer!
) -> CInt {
  let nlSocket = Unmanaged<NLSocket>.fromOpaque(arg).takeUnretainedValue()
  let hdr = nlmsg_hdr(msg)!.pointee

  do {
    let constructFromObject: NLObjectConstructor

    switch nlmsg_get_proto(msg) {
    case NETLINK_ROUTE:
      switch Int(hdr.nlmsg_type) {
      case RTM_DELADDR:
        fallthrough
      case RTM_GETADDR:
        fallthrough
      case RTM_NEWADDR:
        constructFromObject = NLAddressMessage.init
      case RTM_DELLINK:
        fallthrough
      case RTM_GETLINK:
        fallthrough
      case RTM_NEWLINK:
        fallthrough
      case RTM_SETLINK:
        constructFromObject = RTNLLinkMessage.init
      case RTM_DELQDISC:
        fallthrough
      case RTM_GETQDISC:
        fallthrough
      case RTM_NEWQDISC:
        constructFromObject = RTNLTCMessage.init
      case RTM_DELNEIGH:
        fallthrough
      case RTM_GETNEIGH:
        fallthrough
      case RTM_NEWNEIGH:
        constructFromObject = RTNLNeighborMessage.init
      case RTM_DELMDB, RTM_GETMDB, RTM_NEWMDB:
        // Bypass libnl's MDB parser: its rtnl_mdb_entry struct does not
        // expose the per-entry flag byte (MDB_FLAGS_*), so we parse the
        // raw netlink message ourselves.
        do {
          let mdb = try RTNLMDB(rawHeader: nlmsg_hdr(msg)!)
          let mdbMsg: RTNLMDBMessage = hdr.nlmsg_type == UInt16(RTM_DELMDB)
            ? .del(mdb)
            : .new(mdb)
          nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .success(mdbMsg))
        } catch {
          nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .failure(error))
          return CInt(NL_SKIP.rawValue)
        }
        return CInt(NL_OK.rawValue)
      case RTM_DELVLAN, RTM_GETVLAN, RTM_NEWVLAN:
        // Bridge per-port VLAN database notifications are not libnl objects;
        // parse the raw netlink message ourselves (as for MDB).
        do {
          let vlandb = try RTNLVLANDB(rawHeader: nlmsg_hdr(msg)!)
          let vlanMsg: RTNLVLANDBMessage = hdr.nlmsg_type == UInt16(RTM_DELVLAN)
            ? .del(vlandb)
            : .new(vlandb)
          nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .success(vlanMsg))
        } catch {
          nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .failure(error))
          return CInt(NL_SKIP.rawValue)
        }
        return CInt(NL_OK.rawValue)
      case RTM_GETDCB, RTM_SETDCB:
        // dcbnl messages are not libnl objects; parse the raw netlink message ourselves. An
        // RTM_SETDCB reply carries the command result in its body (RTNLDCB.errorCode) rather
        // than via the netlink ACK, so it must be parsed too (not treated as unknown).
        do {
          let dcb = try RTNLDCB(rawHeader: nlmsg_hdr(msg)!)
          nlSocket.yield(
            sequence: hdr.nlmsg_seq,
            withConstructible: .success(RTNLDCBMessage.get(dcb))
          )
        } catch {
          nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .failure(error))
          return CInt(NL_SKIP.rawValue)
        }
        return CInt(NL_OK.rawValue)
      default:
        debugPrint("NLSocket_CB_VALID: unknown NETLINK_ROUTE message type \(hdr.nlmsg_type)")
        throw NLError.invalidArgument
      }
    case NETLINK_NETFILTER:
      constructFromObject = NFNLLogMessage.init
    case NETLINK_GENERIC:
      // The only genl family used is devlink; dump replies are PORT_NEW.
      let gnlh = nlmsg_data(nlmsg_hdr(msg)).assumingMemoryBound(to: genlmsghdr.self).pointee
      guard gnlh.cmd == RTNLDevlink.portNewCommand else {
        return CInt(NL_OK.rawValue)
      }
      do {
        let port = try RTNLDevlinkPort(rawHeader: nlmsg_hdr(msg)!)
        nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .success(port))
      } catch {
        nlSocket.yield(sequence: hdr.nlmsg_seq, withConstructible: .failure(error))
        return CInt(NL_SKIP.rawValue)
      }
      return CInt(NL_OK.rawValue)
    default:
      debugPrint("NLSocket_CB_VALID: unknown NL message \(nlmsg_get_proto(msg))")
      throw NLError.invalidArgument
    }

    let object = try NLObject(msg: msg, constructFromObject: constructFromObject)
    nlSocket.yield(sequence: hdr.nlmsg_seq, with: Result.success(object))
  } catch {
    nlSocket.yield(sequence: hdr.nlmsg_seq, with: Result.failure(error))
    return CInt(NL_SKIP.rawValue)
  }
  return CInt(NL_OK.rawValue)
}

private func NLSocket_CB_FINISH(
  _ msg: OpaquePointer!,
  _ arg: UnsafeMutableRawPointer!
) -> CInt {
  let nlSocket = Unmanaged<NLSocket>.fromOpaque(arg).takeUnretainedValue()
  let hdr = nlmsg_hdr(msg)!.pointee
  nlSocket.finish(sequence: hdr.nlmsg_seq)
  return CInt(NL_STOP.rawValue)
}

private func NLSocket_CB_ACK(
  _ msg: OpaquePointer!,
  _ arg: UnsafeMutableRawPointer!
) -> CInt {
  let nlSocket = Unmanaged<NLSocket>.fromOpaque(arg).takeUnretainedValue()
  let hdr = nlmsg_hdr(msg)!.pointee
  nlSocket.yield(sequence: hdr.nlmsg_seq)
  return CInt(NL_OK.rawValue)
}

private func NLSocket_ErrCB(
  _ nla: UnsafeMutablePointer<sockaddr_nl>!,
  _ err: UnsafeMutablePointer<nlmsgerr>!,
  _ arg: UnsafeMutableRawPointer!
) -> CInt {
  let nlSocket = Unmanaged<NLSocket>.fromOpaque(arg).takeUnretainedValue()
  let hdr = err.pointee.msg
  debugPrint("NLSocket_ErrCB: error \(err.pointee)")
  nlSocket.yield(sequence: hdr.nlmsg_seq, with: Result.failure(Errno(rawValue: -err.pointee.error)))
  return CInt(NL_SKIP.rawValue)
}

public final class NLSocket: @unchecked
Sendable {
  private typealias Continuation = CheckedContinuation<NLObjectConstructible, Error>
  private typealias Stream = AsyncThrowingStream<NLObjectConstructible, Error>
  private typealias Ack = CheckedContinuation<(), Error>
  public typealias NotificationStream = AsyncThrowingStream<NLObjectConstructible, Error>
  public typealias NotificationErrorStream = AsyncStream<Error>

  private enum _Request {
    case continuation(Continuation)
    case stream(Stream.Continuation)
    case ack(Ack)

    var hasMultipleResults: Bool {
      switch self {
      case .stream:
        true
      default:
        false
      }
    }
  }

  let _sk: OpaquePointer!
  let _queue = DispatchQueue(label: "NLSocket")
  private let _readSource: any DispatchSourceRead
  private let _requests = Mutex<[UInt32: _Request]>([:])

  private let _notificationsContinuation: NotificationStream.Continuation

  /// Successfully decoded unsolicited messages. Never terminated by a receive or decode
  /// failure: those are recoverable and are reported on `notificationErrors` instead.
  public let notifications: NotificationStream

  private let _notificationErrorsContinuation: NotificationErrorStream.Continuation

  /// Receive and decode failures that belong to no pending request. The socket stays usable
  /// and only queued messages were lost, so a consumer that mirrors kernel state should
  /// re-read it when one arrives. Only the most recent is buffered.
  public let notificationErrors: NotificationErrorStream

  public init(protocol: Int32) throws {
    var continuation: NotificationStream.Continuation!
    notifications = NotificationStream(bufferingPolicy: .unbounded) { continuation = $0 }
    _notificationsContinuation = continuation

    var errorContinuation: NotificationErrorStream.Continuation!
    notificationErrors = NotificationErrorStream(bufferingPolicy: .bufferingNewest(1)) {
      errorContinuation = $0
    }
    _notificationErrorsContinuation = errorContinuation

    guard let sk = nl_socket_alloc() else { throw NLError.noMemory }
    nl_socket_disable_seq_check(sk)
    _sk = sk

    do {
      try throwingNLError {
        nl_connect(sk, `protocol`)
      }
    } catch {
      // deinit does not run for an initializer that throws
      nl_socket_free(sk)
      throw error
    }
    nl_socket_set_nonblocking(sk)

    let fd = nl_socket_get_fd(sk)
    precondition(fd >= 0)

    _readSource = DispatchSource.makeReadSource(fileDescriptor: fd, queue: _queue)
    // the source outlives the socket until it is cancelled, so it must not retain it; the
    // descriptor stays open until then, as a source's descriptor must
    _readSource.setEventHandler { [weak self] in self?.onReadReady() }
    nonisolated(unsafe) let socket = sk
    _readSource.setCancelHandler { nl_socket_free(socket) }

    nl_socket_modify_cb(
      sk,
      NL_CB_VALID,
      NL_CB_CUSTOM,
      NLSocket_CB_VALID,
      Unmanaged.passUnretained(self).toOpaque()
    )
    nl_socket_modify_cb(
      sk,
      NL_CB_FINISH,
      NL_CB_CUSTOM,
      NLSocket_CB_FINISH,
      Unmanaged.passUnretained(self).toOpaque()
    )
    nl_socket_modify_cb(
      sk,
      NL_CB_ACK,
      NL_CB_CUSTOM,
      NLSocket_CB_ACK,
      Unmanaged.passUnretained(self).toOpaque()
    )
    nl_socket_modify_err_cb(
      sk,
      NL_CB_CUSTOM,
      NLSocket_ErrCB,
      Unmanaged.passUnretained(self).toOpaque()
    )

    _readSource.resume()
  }

  deinit {
    _readSource.cancel()
    _notificationsContinuation.finish()
    _notificationErrorsContinuation.finish()
  }

  public func connect(proto: CInt) throws {
    try throwingNLError { nl_connect(_sk, proto) }
  }

  public func add(membership group: rtnetlink_groups) throws {
    try throwingNLError { nl_socket_add_membership(_sk, CInt(group.rawValue)) }
  }

  public func drop(membership group: rtnetlink_groups) throws {
    try throwingNLError { nl_socket_drop_membership(_sk, CInt(group.rawValue)) }
  }

  public func setPassCred(_ value: Bool) throws {
    try throwingNLError { nl_socket_set_passcred(_sk, value ? 1 : 0) }
  }

  public var messageBufferSize: Int {
    get {
      nl_socket_get_msg_buf_size(_sk)
    }
    set {
      nl_socket_set_msg_buf_size(_sk, newValue)
    }
  }

  public func setAutoAck(_ enabled: Bool) {
    enabled ? nl_socket_enable_auto_ack(_sk) : nl_socket_disable_auto_ack(_sk)
  }

  private func onReadReady() {
    let r = nl_recvmsgs_default(_sk)
    if r == -NLE_AGAIN {
      errno = EAGAIN
    } else if r < 0 {
      yield(sequence: 0, with: Result.failure(NLError(rawValue: -r)))
    }
  }

  public func useNextSequenceNumber() -> UInt32 {
    _queue.sync {
      var nextSequenceNumber: UInt32

      repeat {
        nextSequenceNumber = nl_socket_use_seq(_sk)
      } while nextSequenceNumber == 0

      return nextSequenceNumber
    }
  }

  private func _lookup(sequence: UInt32, forceRemove: Bool) -> _Request? {
    var request: _Request?

    _requests.withLock {
      request = $0[sequence]
      if let request, !request.hasMultipleResults || forceRemove {
        $0.removeValue(forKey: sequence)
      }
    }

    return request
  }

  fileprivate func finish(sequence: UInt32) {
    guard let request = _lookup(sequence: sequence, forceRemove: true),
          case let .stream(continuation) = request
    else {
      return
    }
    continuation.finish()
  }

  fileprivate func yield(sequence: UInt32) {
    if let request = _lookup(sequence: sequence, forceRemove: true),
       case let .ack(continuation) = request
    {
      continuation.resume()
    }
  }

  fileprivate func yield(
    sequence: UInt32,
    with result: Result<NLObject, Error>
  ) {
    let constructible: Result<NLObjectConstructible, Error> = result.flatMap { result in
      Result(catching: { try result.construct() })
    }
    _yield(sequence: sequence, with: constructible)
  }

  fileprivate func yield(
    sequence: UInt32,
    withConstructible result: Result<NLObjectConstructible, Error>
  ) {
    _yield(sequence: sequence, with: result)
  }

  private func _yield(
    sequence: UInt32,
    with result: Result<NLObjectConstructible, Error>
  ) {
    if sequence != 0, let request = _lookup(sequence: sequence, forceRemove: false) {
      switch request {
      case let .continuation(continuation):
        continuation.resume(with: result)
      case let .stream(continuation):
        continuation.yield(with: result)
      case let .ack(continuation):
        if case let .failure(error) = result {
          continuation.resume(throwing: error)
        } else {
          continuation.resume()
        }
      }
    } else if case let .failure(error) = result {
      // yielding this to `notifications` would terminate the stream, leaving the consumer
      // blind to every later message over one dropped or malformed one
      _notificationErrorsContinuation.yield(error)
    } else {
      _notificationsContinuation.yield(with: result)
    }
  }

  func ackRequest(
    message: consuming NLMessage
  ) async throws {
    let sequence = message.sequence
    precondition(sequence != 0)
    return try await withTaskCancellationHandler(operation: {
      try await withCheckedThrowingContinuation { continuation in
        _requests.withLock { $0[sequence] = .ack(continuation) }
        do {
          try message.send(on: self)
        } catch {
          yield(sequence: sequence, with: .failure(error))
        }
      }
    }, onCancel: {
      yield(sequence: sequence, with: .failure(CancellationError()))
    })
  }

  func continuationRequest(
    message: consuming NLMessage
  ) async throws -> NLObjectConstructible {
    let sequence = message.sequence
    precondition(sequence != 0)
    return try await withTaskCancellationHandler(operation: {
      try await withCheckedThrowingContinuation { continuation in
        _requests.withLock { $0[sequence] = .continuation(continuation) }
        do {
          try message.send(on: self)
        } catch {
          yield(sequence: sequence, with: .failure(error))
        }
      }
    }, onCancel: {
      yield(sequence: sequence, with: .failure(CancellationError()))
    })
  }

  func streamRequest(
    message: consuming NLMessage
  ) throws -> AsyncThrowingStream<NLObjectConstructible, Error> {
    let sequence = message.sequence
    var stream: Stream!
    _requests.withLock { requests in
      let _stream = Stream { continuation in
        requests[sequence] = .stream(continuation)
        continuation.onTermination = { @Sendable [weak self] _ in
          self?._requests.withLock { $0[sequence] = nil }
        }
      }
      stream = _stream
    }
    do {
      try message.send(on: self)
    } catch {
      _requests.withLock { $0.removeValue(forKey: sequence) }
      throw error
    }
    return stream
  }
}

public struct NLError: Error, CustomStringConvertible {
  typealias RawValue = CInt

  let rawValue: RawValue

  init(rawValue: RawValue) {
    precondition(rawValue != NLE_SUCCESS)
    self.rawValue = rawValue
  }

  public var description: String {
    String(cString: nl_geterror(rawValue))
  }

  public static let failure = NLError(rawValue: NLE_FAILURE)
  public static let noMemory = NLError(rawValue: NLE_NOMEM)
  public static let invalidArgument = NLError(rawValue: NLE_INVAL)
}

public extension Errno {
  func throwingNLError() throws {
    throw asNLError()
  }

  func asNLError() -> NLError {
    NLError(rawValue: rawValue)
  }
}

@discardableResult
func throwingNLError(_ body: () -> CInt) throws -> CInt {
  let r = body()
  guard r >= 0 else {
    throw NLError(rawValue: -r)
  }
  return r
}

struct NLAttribute {
  fileprivate var _nla: UnsafePointer<nlattr>

  var type: CInt {
    nla_type(_nla)
  }

  var length: CInt {
    nla_len(_nla)
  }

  func get(attrtype: CInt) -> UInt32 {
    nla_get_u32(_nla)
  }
}

public struct NLAddress: Sendable, NLObjectConstructible, CustomStringConvertible {
  private var _addr: NLObject // this is a rtnl_addr, not an nl_addr

  init() {
    let addr = rtnl_addr_alloc()
    _addr = NLObject(consumingObj: addr!)
  }

  init(addr: OpaquePointer) {
    _addr = NLObject(obj: addr)
  }

  public init(object: NLObject) {
    _addr = object
  }

  private var addr: OpaquePointer {
    _addr._obj
  }

  public var label: String {
    String(cString: rtnl_addr_get_label(addr))
  }

  public var index: Int {
    Int(rtnl_addr_get_ifindex(addr))
  }

  public var family: sa_family_t {
    sa_family_t(rtnl_addr_get_family(addr))
  }

  public var prefixLength: Int {
    Int(rtnl_addr_get_prefixlen(addr))
  }

  public var scope: Int {
    Int(rtnl_addr_get_scope(addr))
  }

  /// The address's `IFA_F_*` flags, such as `IFA_F_TENTATIVE` while IPv6 duplicate address
  /// detection is under way and `IFA_F_TEMPORARY` for a privacy address (RFC 8981).
  public var flags: UInt32 {
    UInt32(rtnl_addr_get_flags(addr))
  }

  private func _getSocketAddress(for addr: OpaquePointer?) throws -> SocketAddress {
    guard let addr else { throw Errno.noSuchFileOrDirectory }

    var ss = Glibc.sockaddr_storage()
    var salen = socklen_t(MemoryLayout<sockaddr_storage>.size)

    _ = try withUnsafeMutablePointer(to: &ss) {
      try $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { sa in
        try throwingNLError {
          nl_addr_fill_sockaddr(addr, sa, &salen)
        }
      }
    }

    return ss
  }

  public var localAddress: SocketAddress {
    get throws {
      try _getSocketAddress(for: rtnl_addr_get_local(addr))
    }
  }

  public var peerAddress: SocketAddress {
    get throws {
      try _getSocketAddress(for: rtnl_addr_get_peer(addr))
    }
  }

  public var broadcastAddress: SocketAddress {
    get throws {
      try _getSocketAddress(for: rtnl_addr_get_broadcast(addr))
    }
  }

  public var multicastAddress: SocketAddress {
    get throws {
      try _getSocketAddress(for: rtnl_addr_get_multicast(addr))
    }
  }

  public var anycastAddress: SocketAddress {
    get throws {
      try _getSocketAddress(for: rtnl_addr_get_anycast(addr))
    }
  }

  public var description: String {
    var af = [CChar](repeating: 0, count: 128)
    let _af = af.withUnsafeMutableBytes { nl_af2str(
      rtnl_addr_get_family(addr),
      $0.baseAddress,
      $0.count
    ) }
    var local = [CChar](repeating: 0, count: 128)
    let _local = local.withUnsafeMutableBytes { nl_addr2str(
      rtnl_addr_get_local(addr),
      $0.baseAddress,
      $0.count
    ) }
    return "NLAddress(family: \(String(cString: _af!)), local: \(String(cString: _local!)), index: \(index))"
  }
}

public enum NLAddressMessage: NLObjectConstructible, Sendable {
  case new(NLAddress)
  case del(NLAddress)

  public init(object: NLObject) throws {
    switch object.messageType {
    case RTM_NEWADDR:
      self = .new(NLAddress(object: object))
    case RTM_DELADDR:
      self = .del(NLAddress(object: object))
    default:
      throw NLError.invalidArgument
    }
  }

  public var address: NLAddress {
    switch self {
    case let .new(address):
      address
    case let .del(address):
      address
    }
  }
}

struct NLMessage: ~Copyable {
  struct Flags: OptionSet {
    typealias RawValue = CInt

    var rawValue: RawValue

    init(rawValue: RawValue) {
      self.rawValue = rawValue
    }

    static let request = Flags(rawValue: NLM_F_REQUEST)
    static let multi = Flags(rawValue: NLM_F_MULTI)
    static let ack = Flags(rawValue: NLM_F_ACK)
    static let echo = Flags(rawValue: NLM_F_ECHO)
    static let dump = Flags(rawValue: NLM_F_DUMP)
    static let dumpInterrupted = Flags(rawValue: NLM_F_DUMP_INTR)
    static let dumpFiltered = Flags(rawValue: NLM_F_DUMP_FILTERED)
    static let root = Flags(rawValue: NLM_F_ROOT)
    static let match = Flags(rawValue: NLM_F_MATCH)
    static let atomic = Flags(rawValue: NLM_F_ATOMIC)
    static let replace = Flags(rawValue: NLM_F_REPLACE)
    static let exclusive = Flags(rawValue: NLM_F_EXCL)
    static let create = Flags(rawValue: NLM_F_CREATE)
    static let append = Flags(rawValue: NLM_F_APPEND)
    static let nonRecursive = Flags(rawValue: NLM_F_NONREC)
    static let bulk = Flags(rawValue: NLM_F_BULK)
    static let capped = Flags(rawValue: NLM_F_CAPPED)
    static let extendedAckTlvs = Flags(rawValue: NLM_F_ACK_TLVS)

    static let _add = Flags([.exclusive, .create])
    static let _addOrUpdate = Flags([.create, .replace])
    static let _update = Flags([.replace])
    static let _delete = Flags()
  }

  enum Operation {
    case add
    case addOrUpdate
    case update
    case delete

    var flags: Flags {
      switch self {
      case .add: Flags._add
      case .addOrUpdate: Flags._addOrUpdate
      case .update: Flags._update
      case .delete: Flags._delete
      }
    }
  }

  var _msg: OpaquePointer!

  init(type: CInt, flags: Flags) throws {
    _msg = nlmsg_alloc_simple(type, flags.rawValue)
    guard _msg != nil else { throw NLError.noMemory }
  }

  init(type: CInt, operation: Operation) throws {
    try self.init(type: type, flags: operation.flags)
  }

  init(hdr: UnsafeMutablePointer<nlmsghdr>) throws {
    _msg = nlmsg_convert(hdr)
    guard _msg != nil else { throw NLError.noMemory }
  }

  init(consuming msg: OpaquePointer) {
    _msg = msg
  }

  init(
    socket: NLSocket,
    type: Int,
    flags: Flags = []
  ) throws {
    try self.init(seq: socket.useNextSequenceNumber(), type: type, flags: flags)
  }

  init(
    socket: NLSocket,
    type: Int,
    operation: Operation
  ) throws {
    try self.init(socket: socket, type: type, flags: operation.flags)
  }

  private init(
    pid: UInt32 = UInt32(NL_AUTO_PID),
    seq: UInt32 = UInt32(NL_AUTO_SEQ),
    type: Int,
    flags: Flags = []
  ) throws {
    var nlh = nlmsghdr()
    nlh.nlmsg_type = UInt16(type)
    nlh.nlmsg_flags = UInt16(flags.rawValue)
    nlh.nlmsg_seq = seq
    nlh.nlmsg_pid = pid

    _msg = nlmsg_inherit(&nlh)
  }

  func append(_ data: [UInt8], pad: CInt = CInt(NLMSG_ALIGNTO)) throws {
    var data = data
    try throwingNLError {
      data.withUnsafeMutableBufferPointer {
        nlmsg_append(_msg, $0.baseAddress, $0.count, pad)
      }
    }
  }

  func append(opaque value: UnsafePointer<some Any>) throws {
    try withUnsafeBytes(of: value.pointee) { bytes in
      try throwingNLError {
        nlmsg_append(
          _msg,
          UnsafeMutableRawPointer(mutating: bytes.baseAddress),
          bytes.count,
          CInt(NLMSG_ALIGNTO)
        )
      }
    }
  }

  func appendIfInfo(
    family: sa_family_t = sa_family_t(AF_BRIDGE),
    index: Int = 0,
    flags: UInt32 = 0,
    change: UInt32 = 0
  ) throws {
    var hdr = ifinfomsg()
    hdr.ifi_family = UInt8(family)
    hdr.ifi_index = Int32(index)
    hdr.ifi_flags = flags
    hdr.ifi_change = change
    try withUnsafeBytes(of: &hdr) {
      try append(Array($0))
    }
  }

  func nestStart(attr: CInt) -> NLAttribute {
    NLAttribute(_nla: nla_nest_start(_msg, attr))
  }

  func nestEnd(attr: NLAttribute) {
    nla_nest_end(_msg, UnsafeMutablePointer(mutating: attr._nla))
  }

  func expand(to newlen: Int) throws {
    try throwingNLError { nlmsg_expand(_msg, newlen) }
  }

  func reserve(length: Int, pad: CInt = CInt(NLMSG_ALIGNTO)) throws -> UnsafeMutableRawPointer {
    let ptr = nlmsg_reserve(_msg, length, pad)
    guard let ptr else { throw NLError.noMemory }
    return ptr
  }

  func put(
    pid: UInt32 = UInt32(NL_AUTO_PID),
    seq: UInt32 = UInt32(NL_AUTO_SEQ),
    type: CInt,
    payload: CInt,
    flags: CInt = 0
  ) throws -> UnsafeMutablePointer<nlmsghdr> {
    guard let msghdr = nlmsg_put(_msg, pid, seq, type, payload, flags) else {
      throw NLError.noMemory
    }
    return msghdr
  }

  func put(u8 value: UInt8, for attrtype: CInt) throws {
    try throwingNLError { nla_put_u8(_msg, attrtype, value) }
  }

  func put(u16 value: UInt16, for attrtype: CInt) throws {
    try throwingNLError { nla_put_u16(_msg, attrtype, value) }
  }

  func put(u32 value: UInt32, for attrtype: CInt) throws {
    try throwingNLError { nla_put_u32(_msg, attrtype, value) }
  }

  func put(u64 value: UInt64, for attrtype: CInt) throws {
    try throwingNLError { nla_put_u64(_msg, attrtype, value) }
  }

  func put(data value: [UInt8], for attrtype: CInt) throws {
    _ = try value.withUnsafeBufferPointer { value in
      try throwingNLError {
        nla_put(_msg, attrtype, Int32(value.count), value.baseAddress)
      }
    }
  }

  func put(opaque value: UnsafePointer<some Any>, for attrtype: CInt) throws {
    _ = try withUnsafeBytes(of: value.pointee) { value in
      try throwingNLError {
        nla_put(_msg, attrtype, Int32(value.count), value.baseAddress)
      }
    }
  }

  func put(string value: String, for attrtype: CInt) throws {
    try throwingNLError {
      nla_put_string(_msg, attrtype, value)
    }
  }

  var sequence: UInt32 {
    let hdr = nlmsg_hdr(_msg)!
    return hdr.pointee.nlmsg_seq
  }

  func send(on socket: NLSocket) throws {
    try socket._queue.sync {
      try throwingNLError { nl_send_auto(socket._sk, _msg) }
    }
  }

  deinit {
    nlmsg_free(_msg)
  }
}
