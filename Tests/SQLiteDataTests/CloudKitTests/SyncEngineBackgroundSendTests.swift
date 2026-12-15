#if canImport(CloudKit)
  import ConcurrencyExtras
  import Foundation
  import SQLiteData
  import Testing

  extension BaseCloudKitTests {
    @MainActor
    final class SyncEngineBackgroundSendTests: BaseCloudKitTests, @unchecked Sendable {
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func waitingForAnEngineSnapshotDoesNotBlockMainActor() async throws {
        // Reproduce the lock held by CKSyncEngine checkpoint restoration.
        let engineLock = syncEngine.syncEngines
        let entered = AsyncStream<Void>.makeStream()
        let lookupEntered = AsyncStream<Void>.makeStream()
        let release = DispatchSemaphore(value: 0)
        let fallbackRequired = LockIsolated(false)
        let worker = Task.detached {
          engineLock.withValue { _ in
            entered.continuation.yield()
            release.wait()
          }
        }
        var entryIterator = entered.stream.makeAsyncIterator()
        await entryIterator.next()
        // An escape hatch makes a synchronous-lock regression fail instead of
        // hanging the test runner. The passing path never needs this timeout.
        let fallback = DispatchWorkItem {
          fallbackRequired.withValue { $0 = true }
          release.signal()
        }
        DispatchQueue.global().asyncAfter(deadline: .now() + 5, execute: fallback)
        defer {
          release.signal()
          fallback.cancel()
        }
        let send = Task { @MainActor in
          lookupEntered.continuation.yield()
          try await SyncEngine.sendChangesWhileInactive(engineLock)
        }
        var lookupIterator = lookupEntered.stream.makeAsyncIterator()
        await lookupIterator.next()
        // MainActor can release the constructor while the detached send waits.
        #expect(!fallbackRequired.withValue { $0 })
        release.signal()
        await worker.value
        try await send.value
        #expect(!fallbackRequired.withValue { $0 })
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func backgroundSendDoesNotRestartAStoppedEngine() async throws {
        syncEngine.stop()
        try await SyncEngine.sendChangesWhileInactive(syncEngine.syncEngines)
        #expect(!syncEngine.isRunning)
      }
    }
  }
#endif
