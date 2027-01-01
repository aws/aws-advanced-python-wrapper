#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License").
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

import time

from aws_advanced_python_wrapper.utils.storage.sliding_expiration_cache import \
    SlidingExpirationCache


def test_compute_if_absent(cache_clock):
    cleanup_interval_ns = 50_000_000
    cache = SlidingExpirationCache(cleanup_interval_ns)
    result1 = cache.compute_if_absent(1, lambda _: "a", 1)
    original_item_expiration = cache._cdict._dict[1].expiration_time
    result2 = cache.compute_if_absent(1, lambda _: "b", 5)
    updated_item_expiration = cache._cdict._dict[1].expiration_time

    assert updated_item_expiration > original_item_expiration
    assert "a" == result1
    assert "a" == result2
    assert "a" == cache.get(1)

    cache_clock.return_value = cleanup_interval_ns + 1
    result3 = cache.compute_if_absent(1, lambda _: "b", 5)
    assert "b" == result3
    assert "b" == cache.get(1)


def test_remove():
    cache = SlidingExpirationCache(50_000_000, lambda item: item.should_dispose, lambda item: item.dispose())
    item_to_remove = DisposableItem(should_dispose=True)
    result = cache.compute_if_absent("item_to_remove", lambda _: item_to_remove, 15_000_000_000)
    assert item_to_remove == result

    item_to_cleanup = DisposableItem(should_dispose=True)
    result = cache.compute_if_absent("item_to_cleanup", lambda _: item_to_cleanup, 1)
    assert item_to_cleanup == result

    non_disposable_item = DisposableItem(should_dispose=False)
    result = cache.compute_if_absent("non_disposable_item", lambda _: non_disposable_item, 1)
    assert non_disposable_item == result

    non_expired_item = DisposableItem(should_dispose=True)
    result = cache.compute_if_absent("non_expired_item", lambda _: non_expired_item, 15_000_000_000)
    assert non_expired_item == result

    time.sleep(0.07)  # Python may sleep slightly less than the given value
    cache.remove("item_to_remove")

    assert cache.get("item_to_remove") is None
    assert item_to_remove.disposed is True

    assert cache.get("item_to_cleanup") is None
    assert item_to_cleanup.disposed is True

    assert non_disposable_item == cache.get("non_disposable_item")
    assert non_disposable_item.disposed is False

    assert non_expired_item == cache.get("non_expired_item")
    assert non_expired_item.disposed is False


def test_clear():
    cache = SlidingExpirationCache(50_000_000, lambda item: item.should_dispose, lambda item: item.dispose())
    item1 = DisposableItem(False)
    item2 = DisposableItem(False)
    cache.compute_if_absent(1, lambda _: item1, 15_000_000_000)
    cache.compute_if_absent(2, lambda _: item2, 15_000_000_000)

    assert 2 == len(cache)
    assert item1 == cache.get(1)
    assert item2 == cache.get(2)

    cache.clear()
    assert 0 == len(cache)
    assert cache.get(1) is None
    assert cache.get(2) is None
    assert item1.disposed is True
    assert item2.disposed is True


def test_put_inserts_new_item():
    cache = SlidingExpirationCache(50_000_000)
    cache.put("key", "value", 15_000_000_000)
    assert "value" == cache.get("key")


def test_put_replaces_existing_item():
    cache = SlidingExpirationCache(50_000_000)
    cache.put("key", "old", 15_000_000_000)
    cache.put("key", "new", 15_000_000_000)
    assert "new" == cache.get("key")
    assert 1 == len(cache)


def test_put_disposes_old_item():
    cache = SlidingExpirationCache(50_000_000, item_disposal_func=lambda item: item.dispose())
    old_item = DisposableItem(True)
    new_item = DisposableItem(True)
    cache.put("key", old_item, 15_000_000_000)
    cache.put("key", new_item, 15_000_000_000)
    assert old_item.disposed is True
    assert new_item.disposed is False
    assert new_item == cache.get("key")


def test_put_replaces_item_without_exposing_absent_key():
    seen_during_disposal = []
    cache = SlidingExpirationCache(
        50_000_000, item_disposal_func=lambda item: seen_during_disposal.append(cache.get("key")))
    cache.put("key", "old", 15_000_000_000)

    cache.put("key", "new", 15_000_000_000)

    assert seen_during_disposal == ["new"]
    assert "new" == cache.get("key")


def test_put_without_disposal_func_never_removes_key(mocker):
    cache = SlidingExpirationCache(50_000_000)
    cache.put("key", "old", 15_000_000_000)
    remove = mocker.spy(cache._cdict, "remove")

    cache.put("key", "new", 15_000_000_000)

    remove.assert_not_called()
    assert "new" == cache.get("key")


class DisposableItem:
    def __init__(self, should_dispose):
        self.should_dispose = should_dispose
        self.disposed = False

    def dispose(self):
        self.disposed = True


def test_get_expired_item_returns_none_and_cleanup_disposes_it(cache_clock):
    cleanup_interval_ns = 15_000_000_000
    item_expiration_ns = 1_000
    cache = SlidingExpirationCache(cleanup_interval_ns, item_disposal_func=lambda item: item.dispose())
    item = DisposableItem(should_dispose=True)
    cache.put("key", item, item_expiration_ns)
    cache_clock.return_value = item_expiration_ns + 1

    assert cache.get("key") is None
    assert 1 == len(cache)
    assert item.disposed is False

    cache_clock.return_value = cleanup_interval_ns + 1
    cache.cleanup()

    assert 0 == len(cache)
    assert item.disposed is True


def test_get_expired_non_disposable_item_returns_it(cache_clock):
    item_expiration_ns = 1_000
    cache = SlidingExpirationCache(
        should_dispose_func=lambda item: item.should_dispose, item_disposal_func=lambda item: item.dispose())
    item = DisposableItem(should_dispose=False)
    cache.put("key", item, item_expiration_ns)
    cache_clock.return_value = item_expiration_ns + 1

    assert item == cache.get("key")
    assert item.disposed is False


def test_contains_expired_item_returns_false(cache_clock):
    item_expiration_ns = 1_000
    cache = SlidingExpirationCache()
    cache.put("key", "value", item_expiration_ns)
    assert "key" in cache
    cache_clock.return_value = item_expiration_ns + 1

    assert "key" not in cache
