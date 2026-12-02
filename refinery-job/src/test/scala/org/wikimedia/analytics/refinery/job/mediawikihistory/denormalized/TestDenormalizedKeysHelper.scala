package org.wikimedia.analytics.refinery.job.mediawikihistory.denormalized

import java.sql.Timestamp

import com.holdenkarau.spark.testing.SharedSparkContext
import org.scalatest.{FlatSpec, Matchers}
import org.wikimedia.analytics.refinery.job.mediawikihistory.denormalized.TestHistoryEventHelpers._
import org.wikimedia.analytics.refinery.job.mediawikihistory.page.PageState
import org.wikimedia.analytics.refinery.job.mediawikihistory.user.UserState

class TestDenormalizedKeysHelper extends FlatSpec with Matchers with SharedSparkContext {

  // Reusable fake timestamps
  val t0 = Some(new Timestamp(0L))
  val t1 = Some(new Timestamp(1L))
  val t2 = Some(new Timestamp(2L))
  val t3 = Some(new Timestamp(3L))
  val t4 = Some(new Timestamp(4L))

  /**
    * Tests for compareHistAndStateKeys function
    */

  "compareHistAndStateKeys" should "return -1 if first is smaller than second" in {

    val histKeys: Seq[MediawikiEventKey] =
      Seq(MediawikiEventKey(PartitionKey("wiki1", -1L), None, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki1", 1L), None, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 1L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 2L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 2L), t2, Some(1L)))

    val stateKeys: Seq[StateKey] =
      Seq(StateKey(PartitionKey("wiki1", -1L), t2, t2),
        StateKey(PartitionKey("wiki1", 2L), None, None),
        StateKey(PartitionKey("wiki1", 1L), t2, t3),
        StateKey(PartitionKey("wiki1", 1L), t2, t3),
        StateKey(PartitionKey("wiki3", 1L), t1, None),
        StateKey(PartitionKey("wiki2", 3L), t1, None),
        StateKey(PartitionKey("wiki2", 2L), t3, None))

    histKeys.zip(stateKeys).foreach {
      case (hk, sk) =>
        DenormalizedKeysHelper.compareMediawikiEventAndStateKeys(hk, sk) should equal(-1)
    }
  }

  it should "return 1 if first is bigger than second" in {
    val histKeys: Seq[MediawikiEventKey] = Seq(
      MediawikiEventKey(PartitionKey("wiki1", 2L), None, None),
      MediawikiEventKey(PartitionKey("wiki1", 1L), t2, None),
      MediawikiEventKey(PartitionKey("wiki3", 1L), t1, Some(1L)),
      MediawikiEventKey(PartitionKey("wiki2", 3L), t1, Some(1L)),
      MediawikiEventKey(PartitionKey("wiki2", 2L), t3, Some(1L))
    )

    val stateKeys: Seq[StateKey] = Seq(
      StateKey(PartitionKey("wiki1", 1L), None, None),
      StateKey(PartitionKey("wiki1", 1L), None, t1),
      StateKey(PartitionKey("wiki2", 1L), t1, None),
      StateKey(PartitionKey("wiki2", 2L), t1, None),
      StateKey(PartitionKey("wiki2", 2L), t2, t2)
    )

    histKeys.zip(stateKeys).foreach {
      case (hk, sk) =>
        DenormalizedKeysHelper.compareMediawikiEventAndStateKeys(hk, sk) should equal(1)
    }
  }

  it should "return 0 if first is enclosed in second" in {
    val histKeys: Seq[MediawikiEventKey] =
      Seq(
        MediawikiEventKey(PartitionKey("wiki1", -1L), t2, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki1", 2L), t1, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None))

    val stateKeys: Seq[StateKey] =
      Seq(
        StateKey(PartitionKey("wiki1", -1L), t2, t3),
        StateKey(PartitionKey("wiki1", 2L), None, None),
        StateKey(PartitionKey("wiki1", 1L), None, t3))

    histKeys.zip(stateKeys).foreach {
      case (hk, sk) =>
        DenormalizedKeysHelper.compareMediawikiEventAndStateKeys(hk, sk) should equal(0)
    }
  }



  /**
    * Tests for leftOuterZip function
    */

  "leftOuterZip" should "group ME Events and states by key equality" in {
    val mwKeys =
      Seq(MediawikiEventKey(PartitionKey("wiki1", -1L), None, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki1", 1L), None, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t2, Some(2L)),
        MediawikiEventKey(PartitionKey("wiki2", 1L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 2L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 2L), t4, Some(2L)))
        .map(k => (k, "")).iterator

    val stateKeys =
      Seq(StateKey(PartitionKey("wiki1", -1L), t2, t2),
        StateKey(PartitionKey("wiki1", 1L), t2, t3),
        StateKey(PartitionKey("wiki1", 1L), t3, t4),
        StateKey(PartitionKey("wiki1", 2L), None, None),
        StateKey(PartitionKey("wiki1", 3L), None, None),
        StateKey(PartitionKey("wiki2", 2L), t1, t3),
        StateKey(PartitionKey("wiki2", 2L), t3, None),
        StateKey(PartitionKey("wiki3", 1L), t1, None))
        .map(k => (k, "")).iterator

    val zipper = DenormalizedKeysHelper
      .leftOuterZip[MediawikiEventKey, String, StateKey, String, (MediawikiEventKey, Option[StateKey])](
        DenormalizedKeysHelper.compareMediawikiEventAndStateKeys,
        (mwe, s) => (mwe._1, s.map(_._1)))(mwKeys, stateKeys)

    val result = zipper.toVector

    val expectedResult = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", -1L), None, Some(1L)), None),

      (MediawikiEventKey(PartitionKey("wiki1", 1L), None, None), None),
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)), None),
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t2, Some(2L)), Some(StateKey(PartitionKey("wiki1", 1L), t2, t3))),

      (MediawikiEventKey(PartitionKey("wiki2", 1L), t1, Some(1L)), None),
      (MediawikiEventKey(PartitionKey("wiki2", 2L), t1, Some(1L)), Some(StateKey(PartitionKey("wiki2", 2L), t1, t3))),
      (MediawikiEventKey(PartitionKey("wiki2", 2L), t4, Some(2L)), Some(StateKey(PartitionKey("wiki2", 2L), t3, None)))
    )

    result should contain theSameElementsInOrderAs expectedResult

  }

  /**
    * Tests leftOuterZip in conjunction with user and page update functions
    *
    * Remark: Tests originally written before code refactor, function
    * [[iterateSortedMwEventsAndStates]] is now defined in this test file
    * using refactored code.
    *
    */
  def iterateSortedMwEventsAndStates[S](
                                         updateMwEventFromState: (MediawikiEvent, S) => MediawikiEvent,
                                         stateName: String
                                        )(
                                         keysAndMwEvents: Iterator[(MediawikiEventKey, MediawikiEvent)],
                                         keysAndStates: Iterator[(StateKey, S)]
                                        ): Iterator[MediawikiEvent] = {
    val optJoiner = MediawikiEvent.updateWithOptionalState(updateMwEventFromState, stateName)_
    DenormalizedKeysHelper.leftOuterZip(DenormalizedKeysHelper.compareMediawikiEventAndStateKeys, optJoiner)(keysAndMwEvents, keysAndStates)
  }

  "iterateSortedMwEventsAndStates" should "not update MW Event having user or page ids undefined" in {
    val mwKeys: Seq[MediawikiEventKey] =
      Seq(MediawikiEventKey(PartitionKey("wiki1", -1L), t1, None),
        MediawikiEventKey(PartitionKey("wiki1", -1L), t2, None),
        MediawikiEventKey(PartitionKey("wiki1", 0L), t3, None))

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
      mwKeys.map(k => (k, emptyMwEvent)).iterator,
      Seq.empty[(StateKey, UserState)].iterator)
    result.foreach(mwe => {
      mwe.eventErrors.size should equal(1)
      mwe.eventErrors.head should equal(
          "Negative MW Event id for potential testState update")
    })
  }

  it should "not update MW Event if no state is available in state iterator" in {
    val histKeys: Seq[MediawikiEventKey] =
      Seq(MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None))

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
      histKeys.map(k => (k, emptyMwEvent)).iterator,
      Seq.empty[(StateKey, UserState)].iterator)

    result.foreach(mwe => {
      mwe.eventErrors.size should equal(1)
      mwe.eventErrors.head should equal(
          "No testState match for this MW Event")
    })
  }

  it should "drop states smaller than worked MW Event" in {
    val histKeys: Seq[MediawikiEventKey] =
      Seq(MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t2, None))

    val stateKeys: Seq[StateKey] = Seq(
      StateKey(PartitionKey("wiki1", 0L), t1, t1),
      StateKey(PartitionKey("wiki1", 1L), None, t0),
      StateKey(PartitionKey("wiki1", 1L), t0, t0)
    )

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
        histKeys.map(k => (k, emptyMwEvent)).iterator,
        stateKeys.map(k => (k, fakeUserState(-1L))).iterator)
      .toVector

    result.size should equal(2)
    result(0).eventErrors.size should equal(1)
    result(0).eventErrors.head should equal(
        "No testState match for this MW Event")
    result(1).eventErrors.size should equal(1)
    result(1).eventErrors.head should equal(
        "No testState match for this MW Event")
  }

  it should "not update MW Event smaller than worked state" in {
    val histKeys: Seq[MediawikiEventKey] =
      Seq(MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t2, None))

    val stateKeys: Seq[StateKey] = Seq(
      StateKey(PartitionKey("wiki1", 2L), t1, t1)
    )

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
      histKeys.map(k => (k, emptyMwEvent)).iterator,
      stateKeys.map(k => (k, fakeUserState(-1L))).iterator)

    result.foreach(h => {
      h.eventErrors.size should equal(1)
      h.eventErrors.head should equal(
          "No testState match for this MW Event")
    })
  }

  it should "update MW Event with empty timestamp overlapping worked state being first in its partition" in {
    val keysAndHistories: Seq[(MediawikiEventKey, MediawikiEvent)] = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", 1L), None, None),
        emptyMwEvent)
    )

    val keysAndStates: Seq[(StateKey, UserState)] = Seq(
      (StateKey(PartitionKey("wiki1", 0L), t1, t1), fakeUserState(-1L)),
      (StateKey(PartitionKey("wiki1", 1L), None, t1), fakeUserState(userId = 101L)),
      (StateKey(PartitionKey("wiki1", 1L), t2, t2), fakeUserState(-1L))
    )

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
        keysAndHistories.iterator,
        keysAndStates.iterator)
      .toVector

    result.size should equal(1)

    result(0).eventErrors.size should equal(0)
    result(0).eventUserDetails.userId should equal(Some(101L))

  }

  it should "update MW Event with some timestamp overlapping worked state with no start and end being alone in its partition" in {
    val keysAndHistories: Seq[(MediawikiEventKey, MediawikiEvent)] = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None),
        emptyMwEvent)
    )

    val keysAndStates: Seq[(StateKey, UserState)] = Seq(
      (StateKey(PartitionKey("wiki1", 0L), t1, t1), fakeUserState(-1L)),
      (StateKey(PartitionKey("wiki1", 1L), None, None), fakeUserState(101L)),
      (StateKey(PartitionKey("wiki1", 2L), t2, t2), fakeUserState(-1L))
    )

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
        keysAndHistories.iterator,
        keysAndStates.iterator)
      .toVector

    result.size should equal(1)

    result(0).eventErrors.size should equal(0)
    result(0).eventUserDetails.userId should equal(Some(101L))
  }

  it should "update MW Event with some timestamp overlapping worked state with start and/or end" in {
    val keysAndHistories: Seq[(MediawikiEventKey, MediawikiEvent)] = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t1, None), emptyMwEvent),
      (MediawikiEventKey(PartitionKey("wiki1", 2L), t1, None), emptyMwEvent),
      (MediawikiEventKey(PartitionKey("wiki1", 3L), t2, None), emptyMwEvent)
    )

    val keysAndStates: Seq[(StateKey, UserState)] = Seq(
      (StateKey(PartitionKey("wiki1", 1L), None, t2), fakeUserState(userId = 101L)),
      (StateKey(PartitionKey("wiki1", 2L), t1, None), fakeUserState(userId = 102L)),
      (StateKey(PartitionKey("wiki1", 3L), t1, t3), fakeUserState(userId = 103L))
    )

    val result = iterateSortedMwEventsAndStates(MediawikiEvent.updateWithUserState, "testState")(
        keysAndHistories.iterator,
        keysAndStates.iterator)
      .toVector

    result.size should equal(3)

    result(0).eventErrors.size should equal(0)
    result(0).eventUserDetails.userId should equal(Some(101L))
    result(1).eventErrors.size should equal(0)
    result(1).eventUserDetails.userId should equal(Some(102L))
    result(2).eventErrors.size should equal(0)
    result(2).eventUserDetails.userId should equal(Some(103L))
  }

  /**
    * Tests for mapWithPrevious function
    */

  "mapWithPrevious" should "map ME Events with their previous by partition-key equality" in {
    val mwKeys =
      Seq(MediawikiEventKey(PartitionKey("wiki1", -1L), None, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki1", 1L), None, None),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki1", 1L), t2, Some(2L)),
        MediawikiEventKey(PartitionKey("wiki2", 1L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 2L), t1, Some(1L)),
        MediawikiEventKey(PartitionKey("wiki2", 2L), t4, Some(2L)))
        .map(k => (k, "")).iterator

    val zipper = DenormalizedKeysHelper
      .mapWithPreviouslyComputed[MediawikiEventKey, String, Option[MediawikiEventKey]](
      DenormalizedKeysHelper.compareMediawikiEventPartitionKeys,
      (mwe, pmwe) => (mwe._1, pmwe.map(_._1)))(mwKeys)

    val result = zipper.toVector

    val expectedResult = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", -1L), None, Some(1L)), None),

      (MediawikiEventKey(PartitionKey("wiki1", 1L), None, None), None),
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)), Some(MediawikiEventKey(PartitionKey("wiki1", 1L), None, None))),
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t2, Some(2L)), Some(MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)))),

      (MediawikiEventKey(PartitionKey("wiki2", 1L), t1, Some(1L)), None),

      (MediawikiEventKey(PartitionKey("wiki2", 2L), t1, Some(1L)), None),
      (MediawikiEventKey(PartitionKey("wiki2", 2L), t4, Some(2L)), Some(MediawikiEventKey(PartitionKey("wiki2", 2L), t1, Some(1L))))
    )

    result should contain theSameElementsInOrderAs expectedResult

  }

  /**
    * Tests for leftOuterZipPreferringNext and isAssociatedRevisionOfPageState (T446895)
    */

  "leftOuterZipPreferringNext" should "join the next right item when preferNext is true, and keep the matched one for the next left items" in {
    val leftItems = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(1L)), "null-revision"),
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t2, Some(2L)), "edit")
    ).iterator
    val rightItems = Seq(
      (StateKey(PartitionKey("wiki1", 1L), t0, t3), "before-move"),
      (StateKey(PartitionKey("wiki1", 1L), t3, None), "after-move")
    ).iterator

    val result = DenormalizedKeysHelper
      .leftOuterZipPreferringNext[MediawikiEventKey, String, StateKey, String, (String, Option[String])](
        DenormalizedKeysHelper.compareMediawikiEventAndStateKeys,
        (l, r) => (l._2, r.map(_._2)),
        (l, r) => l._2 == "null-revision" && r._2 == "after-move")(leftItems, rightItems)
      .toVector

    result should contain theSameElementsInOrderAs Seq(
      ("null-revision", Some("after-move")),
      ("edit", Some("before-move")))
  }

  def movePageState(title: String, logParams: Option[Map[String, String]], pageId: Long = 1L) = PageState(
    wikiDb = "wiki1",
    pageId = Some(pageId),
    causedByEventType = "move",
    titleHistorical = title,
    title = "New",
    namespaceHistorical = 0,
    namespaceIsContentHistorical = true,
    namespace = 0,
    namespaceIsContent = true,
    isDeleted = false,
    sourceLogParams = logParams
  )

  def revisionEvent(revId: Long, pageId: Long = 1L) = emptyMwEvent.copy(
    wikiDb = "wiki1",
    eventEntity = "revision",
    pageDetails = MediawikiEventPageDetails(pageId = Some(pageId)),
    revisionDetails = MediawikiEventRevisionDetails(revId = Some(revId))
  )

  "isAssociatedRevisionOfPageState" should "be true when the state log names the revision" in {
    val state = movePageState("New", Some(Map("4::target" -> "New", "associated_rev_id" -> "10")))
    DenormalizedKeysHelper.isAssociatedRevisionOfPageState(revisionEvent(10L), state) should equal(true)
  }

  it should "be false for another revision, another page, or a log without associated_rev_id" in {
    val state = movePageState("New", Some(Map("4::target" -> "New", "associated_rev_id" -> "10")))
    DenormalizedKeysHelper.isAssociatedRevisionOfPageState(revisionEvent(11L), state) should equal(false)
    DenormalizedKeysHelper.isAssociatedRevisionOfPageState(revisionEvent(10L, pageId = 2L), state) should equal(false)
    DenormalizedKeysHelper.isAssociatedRevisionOfPageState(
      revisionEvent(10L), movePageState("New", Some(Map("4::target" -> "New")))) should equal(false)
    DenormalizedKeysHelper.isAssociatedRevisionOfPageState(
      revisionEvent(10L), movePageState("New", None)) should equal(false)
    DenormalizedKeysHelper.isAssociatedRevisionOfPageState(emptyMwEvent, state) should equal(false)
  }

  "Page zip" should "give a move null revision the title after the move when the log entry is in a later second" in {
    // Revision 10 is the null revision of the move. Its timestamp t1 is before the move log
    // entry at t3, so by timestamp it is in the state before the move.
    val revisions = Seq(
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t1, Some(10L)), revisionEvent(10L)),
      (MediawikiEventKey(PartitionKey("wiki1", 1L), t2, Some(11L)), revisionEvent(11L))
    ).iterator
    val states = Seq(
      (StateKey(PartitionKey("wiki1", 1L), t0, t3), movePageState("Old", None)),
      (StateKey(PartitionKey("wiki1", 1L), t3, None),
        movePageState("New", Some(Map("4::target" -> "New", "associated_rev_id" -> "10"))))
    ).iterator

    val result = DenormalizedKeysHelper
      .leftOuterZipPreferringNext[MediawikiEventKey, MediawikiEvent, StateKey, PageState, MediawikiEvent](
        DenormalizedKeysHelper.compareMediawikiEventAndStateKeys,
        MediawikiEvent.updateWithOptionalPage(),
        (mwEvent, nextState) => DenormalizedKeysHelper.isAssociatedRevisionOfPageState(mwEvent._2, nextState._2)
      )(revisions, states)
      .toVector

    result.map(_.pageDetails.pageTitleHistorical) should contain theSameElementsInOrderAs Seq(Some("New"), Some("Old"))
  }

}
