"""The query methods with several topics, on a real equipment tree (a mocked tree hid that only get, set and revert
handled a list)."""
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from volttron.driver.base.config import DeviceConfig, PointConfig

from platform_driver.agent import PlatformDriverConfig
from platform_driver.equipment import EquipmentTree


class TestQueriesWithSeveralTopicsOnARealTree:
    """last, status and the semantic queries pass a list of topics to the tree; get builds its plan from one."""

    @pytest.fixture
    def PDA(self, base_PDA):
        agent = SimpleNamespace(config=PlatformDriverConfig(), vip=MagicMock(), core=MagicMock(), poll_schedulers={})
        tree = EquipmentTree(agent)
        self.remote = MagicMock(name='remote')
        tree.add_device('devices/site/pv', DeviceConfig(), self.remote,
                        [PointConfig(volttron_point_name=n) for n in ('W', 'Hz', 'W_SF')])
        tree.get_node('devices/site/pv/W_SF').last_value = -1
        base_PDA.equipment_tree = tree
        return base_PDA

    def test_last_with_a_list_of_topics(self, PDA):
        result = PDA.last(['devices/site/pv/W_SF', 'site/pv/Hz'])
        assert set(result) == {'site/pv/W_SF', 'site/pv/Hz'} and result['site/pv/W_SF']['value'] == -1

    def test_semantic_last_with_the_topics_a_query_resolves_to(self, PDA):
        PDA.semantic_query = MagicMock(return_value=['devices/site/pv/W', 'devices/site/pv/W_SF'])
        assert set(PDA.semantic_last('query')) == {'site/pv/W', 'site/pv/W_SF'}

    def test_enable_and_disable_with_a_list_of_topics(self, PDA):
        PDA._add_fields_to_device_configuration_for_save = MagicMock()
        PDA.disable(['devices/site/pv/W', 'site/pv/Hz'])
        assert sorted(p.identifier for p in PDA.equipment_tree.find_points('site/pv') if p.config.active is False) == [
            'devices/site/pv/Hz', 'devices/site/pv/W']
        PDA.semantic_query = MagicMock(return_value=['devices/site/pv/W'])
        PDA.semantic_enable('query')
        assert PDA.equipment_tree.get_node('devices/site/pv/W').config.active is True

    def test_an_empty_list_of_topics_selects_no_point(self, PDA):
        assert PDA.last([]) == {} and PDA.build_query_plan([]) == {}

    def test_build_query_plan_with_a_list_still_groups_by_remote(self, PDA):
        plan = PDA.build_query_plan(['devices/site/pv/W', 'devices/site/pv/Hz'])
        assert {p.identifier for p in plan[self.remote]} == {'devices/site/pv/W', 'devices/site/pv/Hz'}
