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

import pytest

from aws_advanced_python_wrapper.utils.iam_utils import IamAuthUtils

FIRST = ("AKIAFIRST", "first-secret", None)
SECOND = ("AKIASECOND", "second-secret", None)


def identity_for(credentials):
    return IamAuthUtils.get_credentials_identity(*credentials)


def key_for(credentials, scope=IamAuthUtils.CACHE_KEY_SCOPE_IAM):
    return IamAuthUtils.get_identity_cache_key(
        scope, [identity_for(credentials)], "iamdemo", "db.cluster-xyz.us-east-1.rds.amazonaws.com", 5432, "us-east-1")


def test_two_identities_on_one_endpoint_do_not_share_a_key():
    assert key_for(FIRST) != key_for(SECOND)


def test_the_same_identity_reuses_its_key():
    assert key_for(FIRST) == key_for(FIRST)


def test_a_wrong_secret_with_the_right_access_key_id_misses():
    assert identity_for(("AKIAFIRST", "first-secret", None)) != identity_for(("AKIAFIRST", "wrong-secret", None))


def test_a_refreshed_session_token_changes_the_identity():
    assert identity_for(("ASIA1", "secret", "token-1")) != identity_for(("ASIA1", "secret", "token-2"))


def test_the_identity_holds_no_credential_material():
    value = identity_for(("AKIAFIRST", "first-secret", "session-token"))
    assert "AKIAFIRST" not in value
    assert "first-secret" not in value
    assert "session-token" not in value


def test_the_key_holds_no_credential_material():
    assert "first-secret" not in key_for(FIRST)


def test_plugins_do_not_share_an_entry():
    assert key_for(FIRST, IamAuthUtils.CACHE_KEY_SCOPE_IAM) != key_for(FIRST, IamAuthUtils.CACHE_KEY_SCOPE_OKTA)


def test_a_hashed_password_separates_federated_identities():
    assert (IamAuthUtils.hash_cache_key_secret("password-a")
            != IamAuthUtils.hash_cache_key_secret("password-b"))
    assert IamAuthUtils.hash_cache_key_secret(None) is None
    assert "password-a" not in str(IamAuthUtils.hash_cache_key_secret("password-a"))


def test_components_are_escaped_so_they_cannot_run_together():
    assert (IamAuthUtils.get_identity_cache_key("iam", ["x"], "a:b", "host", 5432, "us-east-1")
            != IamAuthUtils.get_identity_cache_key("iam", ["b", "x"], "a", "host", 5432, "us-east-1"))


def test_the_deprecated_identity_less_key_warns():
    with pytest.deprecated_call():
        IamAuthUtils.get_cache_key("iamdemo", "host", 5432, "us-east-1")


def test_a_session_without_credentials_gets_the_sentinel():
    class NoCredentials:
        def get_credentials(self):
            return None

    identity = IamAuthUtils.get_session_credentials_identity(NoCredentials())
    assert identity == IamAuthUtils.NO_CREDENTIALS
    assert identity != identity_for(FIRST)
