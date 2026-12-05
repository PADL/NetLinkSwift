//
// Copyright (c) 2026 PADL Software Pty Ltd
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

import CNetLink
import Glibc
@testable import NetLink
import SystemPackage
import XCTest

final class RTNLLinkControlTests: XCTestCase {
  /// A request's header, its ifinfomsg, and its IFLA_IFNAME if it has one.
  private func parse(
    _ msg: OpaquePointer
  ) -> (header: nlmsghdr, ifinfo: ifinfomsg, name: String?) {
    let hdr = nlmsg_hdr(msg)!
    let ifinfo = nlmsg_data(hdr).assumingMemoryBound(to: ifinfomsg.self).pointee
    let attr = nlmsg_find_attr(hdr, CInt(MemoryLayout<ifinfomsg>.size), CInt(IFLA_IFNAME))
    return (hdr.pointee, ifinfo, attr.map { String(cString: nla_get_string($0)) })
  }

  func testSetLinkUpChangesOnlyIFFUp() throws {
    let socket = try NLSocket(protocol: NETLINK_ROUTE)
    let message = try socket._setLinkUpMessage(index: 7, name: nil, up: true)
    let (header, ifinfo, name) = parse(message._msg)
    XCTAssertEqual(Int(header.nlmsg_type), RTM_SETLINK)
    XCTAssertEqual(CInt(header.nlmsg_flags) & NLM_F_ACK, NLM_F_ACK)
    XCTAssertEqual(ifinfo.ifi_family, UInt8(AF_UNSPEC))
    XCTAssertEqual(ifinfo.ifi_index, 7)
    XCTAssertEqual(ifinfo.ifi_flags, UInt32(IFF_UP))
    XCTAssertEqual(ifinfo.ifi_change, UInt32(IFF_UP))
    XCTAssertNil(name)
  }

  func testSetLinkDownByNameClearsIFFUpInItsChangeMask() throws {
    let socket = try NLSocket(protocol: NETLINK_ROUTE)
    let message = try socket._setLinkUpMessage(index: 0, name: "eth9", up: false)
    let (_, ifinfo, name) = parse(message._msg)
    XCTAssertEqual(ifinfo.ifi_index, 0)
    XCTAssertEqual(ifinfo.ifi_flags, 0)
    XCTAssertEqual(ifinfo.ifi_change, UInt32(IFF_UP))
    XCTAssertEqual(name, "eth9")
  }

  func testDeleteLinkNamesTheLinkByIndexOrName() throws {
    let socket = try NLSocket(protocol: NETLINK_ROUTE)
    let byIndex = try socket._deleteLinkMessage(index: 7, name: nil)
    let (header, ifinfo, noName) = parse(byIndex._msg)
    XCTAssertEqual(Int(header.nlmsg_type), RTM_DELLINK)
    XCTAssertEqual(CInt(header.nlmsg_flags) & NLM_F_ACK, NLM_F_ACK)
    XCTAssertEqual(ifinfo.ifi_index, 7)
    XCTAssertNil(noName)

    let byName = try socket._deleteLinkMessage(index: 0, name: "eth9")
    let (_, nameInfo, name) = parse(byName._msg)
    XCTAssertEqual(nameInfo.ifi_index, 0)
    XCTAssertEqual(name, "eth9")
  }

  // MARK: - against the kernel, with CAP_NET_ADMIN (`unshare -rn swift test` unprivileged)

  /// Creates a dummy link, or skips the test if this process may not.
  private func addDummyLink(_ name: String) throws {
    let sk = try XCTUnwrap(nl_socket_alloc())
    defer { nl_socket_free(sk) }
    let link = try XCTUnwrap(rtnl_link_alloc())
    defer { rtnl_link_put(link) }
    rtnl_link_set_name(link, name)
    rtnl_link_set_type(link, "dummy")
    var status = nl_connect(sk, NETLINK_ROUTE)
    if status >= 0 { status = rtnl_link_add(sk, link, NLM_F_CREATE | NLM_F_EXCL) }
    guard status >= 0 else {
      throw XCTSkip("cannot create a dummy link: \(String(cString: nl_geterror(status)))")
    }
  }

  private func flags(of name: String, socket: NLSocket) async throws -> Int {
    var flags: Int?
    for try await link in try await socket.getLinks(family: sa_family_t(AF_UNSPEC)) {
      if link.name == name { flags = link.flags }
    }
    return try XCTUnwrap(flags, "no link \(name)")
  }

  private func assertNoSuchDevice(_ body: () async throws -> ()) async {
    do {
      try await body()
      XCTFail("a request for a missing link succeeded")
    } catch {
      XCTAssertEqual(error as? Errno, .operationNotSupportedByDevice) // ENODEV
    }
  }

  func testLinkByNameIsSetUpAndDownAndDeleted() async throws {
    let name = "nlswtest0"
    try addDummyLink(name)
    let socket = try NLSocket(protocol: NETLINK_ROUTE)
    let noARP = try await flags(of: name, socket: socket) & Int(IFF_NOARP)

    try await socket.setLink(name: name, up: true)
    var linkFlags = try await flags(of: name, socket: socket)
    XCTAssertNotEqual(linkFlags & Int(IFF_UP), 0)
    XCTAssertEqual(linkFlags & Int(IFF_NOARP), noARP)

    try await socket.setLink(name: name, up: false)
    linkFlags = try await flags(of: name, socket: socket)
    XCTAssertEqual(linkFlags & Int(IFF_UP), 0)
    XCTAssertEqual(linkFlags & Int(IFF_NOARP), noARP)

    try await socket.deleteLink(name: name)
    XCTAssertEqual(if_nametoindex(name), 0)
    await assertNoSuchDevice { try await socket.deleteLink(name: name) }
    await assertNoSuchDevice { try await socket.setLink(name: name, up: true) }
  }

  func testLinkByIndexIsSetUpAndDeleted() async throws {
    let name = "nlswtest1"
    try addDummyLink(name)
    let socket = try NLSocket(protocol: NETLINK_ROUTE)
    let index = Int(if_nametoindex(name))
    XCTAssertNotEqual(index, 0)

    try await socket.setLink(index: index, up: true)
    let linkFlags = try await flags(of: name, socket: socket)
    XCTAssertNotEqual(linkFlags & Int(IFF_UP), 0)

    try await socket.deleteLink(index: index)
    XCTAssertEqual(if_nametoindex(name), 0)
    await assertNoSuchDevice { try await socket.deleteLink(index: index) }
  }
}
