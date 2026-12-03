# encoding: utf-8
import logging
import time
from typing import Mapping

from . import helpers
from .replication_manager import ReplicationManager

from .types import ElectionVote, ReplicaInfos
from .zk import Zookeeper, ZookeeperException

STATUS_CLEANUP = 'cleanup'
STATUS_FAILED = 'failed'
STATUS_DONE = 'done'
STATUS_SELECTION = 'selection'
STATUS_REGISTRATION = 'registration'


class ElectionError(Exception):
    """Base exception for all exceptions in election logic"""


class StatusChangeError(ElectionError):

    def __str__(self):
        return 'Failed to change election status.'


class NoWinnerError(ElectionError):

    def __str__(self):
        return 'No winner found in election.'


class VoteFailError(ElectionError):

    def __str__(self):
        return 'Failed to vote in election.'


class CleanupError(ElectionError):

    def __str__(self):
        return 'Failed to clean up current votes.'


class ElectionTimeout(ElectionError):

    def __str__(self):
        return 'Election process timed out.'


class FailoverElection(object):
    """
    Contains logic needed for failover election
    """

    def __init__(
        self,
        _zk: Zookeeper,
        timeout: int,
        replics_info: ReplicaInfos,
        replication_manager: ReplicationManager,
        allow_data_loss: bool,
        host_priority: int,
        host_lsn: str,
        quorum_size: int,
    ):
        self._zk = _zk
        self._timeout = timeout
        self._replica_infos = replics_info
        self._replication_manager = replication_manager
        self._allow_data_loss = allow_data_loss
        self._host_priority = host_priority
        self._host_lsn = host_lsn
        self._quorum_size = quorum_size

    def _get_host_vote(self, hostname: str) -> ElectionVote | None:
        return self._zk.get_election_host_vote(hostname)

    def _collect_votes(self) -> dict[str, ElectionVote]:
        votes: dict[str, ElectionVote] = {}
        app_name_map = {helpers.app_name_from_fqdn(host): host for host in self._zk.get_ha_hosts()}
        for info in self._replica_infos:
            app_name = info.require('application_name')
            if not app_name:
                continue
            replica = app_name_map.get(app_name)
            if not replica:
                continue
            vote = self._get_host_vote(replica)
            if vote is not None:
                votes[replica] = vote
        logging.info('Collected votes are: %s', votes)
        return votes

    @staticmethod
    def _determine_election_winner(votes: Mapping[str, ElectionVote | None]) -> str:
        best_vote = None
        winner = None

        for replica, vote in votes.items():
            if vote is None:
                continue
            if best_vote is None or vote > best_vote:
                best_vote = vote
                winner = replica
        if winner is None:
            raise NoWinnerError
        return winner

    def _vote_in_election(self):
        logging.debug(f"Going to vote in election: lsn {self._host_lsn}, prio {self._host_priority}")
        if not self._zk.write_election_vote(self._host_lsn, self._host_priority):
            raise VoteFailError
        logging.info("Successfully voted")

    def _is_election_valid(self, votes: dict[str, ElectionVote]) -> bool:
        if len(votes) < self._quorum_size:
            logging.error('Not enough votes for quorum.')
            return False
        is_promote_safe = self._replication_manager.is_promote_safe(
            votes,
            replica_infos=self._replica_infos,
        )
        if not self._allow_data_loss and not is_promote_safe:
            logging.error('Sync replica vote is required but was not found.')
            return False
        return True

    def _cleanup_votes(self):
        for replica in self._zk.get_ha_hosts():
            if not self._zk.delete_election_vote(replica):
                raise CleanupError

    def _await_election_status(self, status):
        if not helpers.await_for(
                lambda: self._zk.get_election_status() == status,
                self._timeout,
                f'election status {status}',
        ):
            raise ElectionTimeout

    def _await_lock_holder_fits(self, lock, condition, condition_name):
        return helpers.await_for(
            lambda: condition(self._zk.get_current_lock_holder(lock)),
            self._timeout,
            condition_name,
        )

    def _write_election_status(self, status):
        logging.debug('Changing election status to: %s', status)
        if not self._zk.write_election_status(status):
            raise StatusChangeError

    def _participate_in_election(self):
        """
        Logic for election participant.
        :return: 'True' only if this host became a new leader as a result of election.
        """
        #
        # The order of actions inside this function is very important and was validated to avoid race conditions.
        #
        logging.info('Participate in election')
        self._await_election_status(STATUS_REGISTRATION)
        self._vote_in_election()
        self._await_election_status(STATUS_DONE)
        if self._zk.get_election_winner() == helpers.get_hostname():
            if not self._zk.try_acquire_lock(self._zk.PRIMARY_LOCK_PATH, timeout=self._timeout):
                return False
            if not self._await_lock_holder_fits(
                    self._zk.ELECTION_MANAGER_LOCK_PATH,
                    lambda holder: holder is None,
                    f'lock {self._zk.ELECTION_MANAGER_LOCK_PATH} is empty',
            ):
                raise ElectionTimeout
            if self._zk.get_election_status() == STATUS_FAILED:
                self._zk.release_lock(self._zk.PRIMARY_LOCK_PATH)
                return False
            return True
        return False

    def _manage_election(self):
        """
        Logic for election manager. Each election is guaranteed to have single manager.
        :return: 'True' only if this host became a new leader as a result of election.
        """
        #
        # The order of actions inside this function is very important and was validated to avoid race conditions.
        #
        logging.info('Manage election')
        self._cleanup_votes()
        self._write_election_status(STATUS_REGISTRATION)
        self._vote_in_election()
        ha_host_count = len(self._zk.get_ha_hosts() or [])
        registration_deadline = time.monotonic() + self._timeout / 2.0
        # Usually the former primary is an HA host but does not vote, so wait for ha_host_count - 1 votes.
        # If the former primary has stream_from, it is not HA, so votes can exceed ha_host_count - 1.
        while time.monotonic() < registration_deadline:
            try:
                votes = self._collect_votes()
                if len(votes) >= ha_host_count - 1:
                    break
            except ZookeeperException:
                logging.warning('Could not collect election votes during registration; retrying', exc_info=True)
            remaining = registration_deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.5, remaining))
        self._write_election_status(STATUS_SELECTION)
        votes = self._collect_votes()
        if not self._is_election_valid(votes):
            return False
        winner_host = FailoverElection._determine_election_winner(votes)
        logging.info('Elected %s', winner_host)
        if not self._zk.write_election_winner(winner_host):
            return False
        self._write_election_status(STATUS_DONE)
        if winner_host == helpers.get_hostname():
            return self._zk.try_acquire_lock(self._zk.PRIMARY_LOCK_PATH, timeout=self._timeout)
        if not self._await_lock_holder_fits(
                self._zk.PRIMARY_LOCK_PATH,
                lambda holder: holder is not None,
                f'lock {self._zk.PRIMARY_LOCK_PATH} is not empty',
        ):
            self._write_election_status(STATUS_FAILED)
            raise ElectionTimeout
        return False

    def make_election(self, election_loser_timeout: int):
        """
        Take part in election as participant or as a manager.
        Returns True if this host is election winner and False otherwise.
        """
        #
        # The order of actions inside this function is very important and was validated to avoid race conditions.
        #
        if not self._zk.try_acquire_lock(self._zk.ELECTION_ENTER_LOCK_PATH, allow_queue=True, timeout=self._timeout):
            return False
        if self._zk.get_current_lock_holder(self._zk.ELECTION_MANAGER_LOCK_PATH):
            self._zk.release_lock(self._zk.ELECTION_ENTER_LOCK_PATH)
            result = self._participate_in_election()
            if not result and election_loser_timeout > 0:
                logging.debug('Sleep for test purposes for an election loser %s' % election_loser_timeout)
                time.sleep(election_loser_timeout)
            return result

        if self._zk.get_current_lock_holder(self._zk.PRIMARY_LOCK_PATH):
            return False
        self._write_election_status(STATUS_CLEANUP)
        if not self._zk.try_acquire_lock(self._zk.ELECTION_MANAGER_LOCK_PATH, timeout=self._timeout):
            return False
        try:
            self._zk.release_lock(self._zk.ELECTION_ENTER_LOCK_PATH)
            is_winner = self._manage_election()
        finally:
            self._zk.release_lock(self._zk.ELECTION_MANAGER_LOCK_PATH)
        return is_winner
