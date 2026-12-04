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
import XCTest

final class NLAddressTests: XCTestCase {
  /// The loopback interface's ::1 is configured by the kernel, so it is permanent and has
  /// completed duplicate address detection.
  func testLoopbackIPv6AddressIsPermanentAndNotTentative() async throws {
    let socket = try NLSocket(protocol: NETLINK_ROUTE)
    var loopback: NLAddress?
    for try await address in try await socket.getAddresses(family: sa_family_t(AF_INET6)) {
      if address.index == Int(if_nametoindex("lo")) { loopback = address }
    }
    guard let loopback else { throw XCTSkip("no IPv6 address on lo") }
    XCTAssertNotEqual(loopback.flags & UInt32(IFA_F_PERMANENT), 0)
    XCTAssertEqual(loopback.flags & UInt32(IFA_F_TENTATIVE), 0)
  }
}
