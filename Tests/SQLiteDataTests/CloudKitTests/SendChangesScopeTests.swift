#if canImport(CloudKit)
  import CloudKit
  import Foundation
  import SQLiteData
  import Testing

  extension BaseCloudKitTests {
    @MainActor
    final class SendChangesScopeTests: BaseCloudKitTests, @unchecked Sendable {
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func recordScopeMatchesCloudKitWithValueEqualIDsAndDistinctZones() {
        let zone = CKRecordZone.ID(zoneName: "collection", ownerName: "owner")
        let otherZone = CKRecordZone.ID(zoneName: "other", ownerName: "owner")
        let otherOwner = CKRecordZone.ID(zoneName: "collection", ownerName: "other-owner")
        let selected = CKRecord.ID(recordName: "selected", zoneID: zone)
        let equalID = CKRecord.ID(
          recordName: "selected",
          zoneID: CKRecordZone.ID(zoneName: "collection", ownerName: "owner")
        )
        let changes: [CKSyncEngine.PendingRecordZoneChange] = [
          .saveRecord(CKRecord.ID(recordName: "selected", zoneID: otherZone)),
          .deleteRecord(equalID),
          .saveRecord(CKRecord.ID(recordName: "unselected", zoneID: zone)),
          .saveRecord(equalID),
          .deleteRecord(CKRecord.ID(recordName: "selected", zoneID: otherOwner)),
        ]
        let scope = CKSyncEngine.SendChangesOptions.Scope.recordIDs([selected, selected])
        let actual = SyncEngine.filterPendingRecordZoneChanges(changes, scope: scope)
        #expect(actual == changes.filter(scope.contains))
        #expect(actual == [.deleteRecord(equalID), .saveRecord(equalID)])
        #expect(
          SyncEngine.filterPendingRecordZoneChanges(changes, scope: .recordIDs([])).isEmpty
        )
        #expect(SyncEngine.filterPendingRecordZoneChanges([], scope: scope).isEmpty)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func otherScopesKeepCloudKitSemanticsAndOrder() {
        let first = CKRecordZone.ID(zoneName: "first", ownerName: "owner")
        let second = CKRecordZone.ID(zoneName: "second", ownerName: "owner")
        let changes: [CKSyncEngine.PendingRecordZoneChange] = [
          .saveRecord(CKRecord.ID(recordName: "a", zoneID: first)),
          .deleteRecord(CKRecord.ID(recordName: "b", zoneID: second)),
          .deleteRecord(CKRecord.ID(recordName: "c", zoneID: first)),
        ]
        let scopes: [CKSyncEngine.SendChangesOptions.Scope] = [
          .all, .zoneIDs([first]), .zoneIDs([]), .allExcluding([first]), .allExcluding([]),
        ]
        for scope in scopes {
          #expect(
            SyncEngine.filterPendingRecordZoneChanges(changes, scope: scope)
              == changes.filter(scope.contains)
          )
        }
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func scopedBatchSendsSelectedSaveAndDeleteAndRetainsOtherWork() async throws {
        try await userDatabase.userWrite { db in
          try db.seed {
            RemindersList(id: 1, title: "Delete")
            RemindersList(id: 2, title: "Selected")
            RemindersList(id: 3, title: "Retained")
          }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await userDatabase.userWrite { db in
          try RemindersList.find(1).delete().execute(db)
          try RemindersList.find(2).update { $0.title = "Selected updated" }.execute(db)
          try RemindersList.find(3).update { $0.title = "Retained updated" }.execute(db)
        }
        let selectedIDs = [RemindersList.recordID(for: 1), RemindersList.recordID(for: 2)]
        try await syncEngine.processPendingRecordZoneChanges(
          options: CKSyncEngine.SendChangesOptions(scope: .recordIDs(selectedIDs)), scope: .private
        )
        #expect(throws: CKError.self) {
          try syncEngine.private.database.record(for: RemindersList.recordID(for: 1))
        }
        #expect(
          try syncEngine.private.database.record(for: RemindersList.recordID(for: 2))
            .encryptedValues["title"] as? String == "Selected updated"
        )
        #expect(
          try syncEngine.private.database.record(for: RemindersList.recordID(for: 3))
            .encryptedValues["title"] as? String == "Retained"
        )
        #expect(
          syncEngine.private.state.pendingRecordZoneChanges.contains(
            .saveRecord(RemindersList.recordID(for: 3)))
        )
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(
          try syncEngine.private.database.record(for: RemindersList.recordID(for: 3))
            .encryptedValues["title"] as? String == "Retained updated"
        )
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func largeQueueMembershipMeasurement() {
        // Bound the native comparison work to 1/100 of the measured device
        // queue (125,000 pending changes and 9,669 selected record IDs).
        let zone = CKRecordZone.ID(zoneName: "collection", ownerName: "owner")
        let changes: [CKSyncEngine.PendingRecordZoneChange] = (0..<12_500).map {
          let id = CKRecord.ID(recordName: "record-\($0)", zoneID: zone)
          return $0.isMultiple(of: 2) ? .saveRecord(id) : .deleteRecord(id)
        }
        let ids = (0..<967).map { CKRecord.ID(recordName: "record-\($0 * 12)", zoneID: zone) }
        let scope = CKSyncEngine.SendChangesOptions.Scope.recordIDs(ids)
        let clock = ContinuousClock()
        let nativeStart = clock.now
        let expected = changes.filter(scope.contains)
        let nativeDuration = nativeStart.duration(to: clock.now)
        let indexedStart = clock.now
        let actual = SyncEngine.filterPendingRecordZoneChanges(changes, scope: scope)
        let indexedDuration = indexedStart.duration(to: clock.now)
        #expect(actual == expected)
        #expect(actual.count == ids.count)
        print(
          "Scope membership: pending=12500 selected=967 native=\(nativeDuration) indexed=\(indexedDuration)"
        )
      }
    }
  }
#endif
