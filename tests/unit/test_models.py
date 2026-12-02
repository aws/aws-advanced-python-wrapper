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

from aws_advanced_python_wrapper.encryption.models import (mask_arn,
                                                           mask_error_text,
                                                           mask_key_id)

ACCOUNT_ARN_PREFIX = "arn:aws:kms:us-east-1:123456789012:"
# U+0378 is unassigned on every supported Python version.
CONTROL_CHARACTERS = ["\n", "\x1b", "\u2028", "\u2029", "\u202e", "\u0378"]


def test_mask_key_id_none_returns_none():
    assert mask_key_id(None) is None


def test_mask_arn_none_returns_none():
    assert mask_arn(None) is None


@pytest.mark.parametrize("character", CONTROL_CHARACTERS)
def test_mask_arn_replaces_control_characters(character):
    arn = f"{ACCOUNT_ARN_PREFIX}key/1234abcd-12ab-34cd-56ef-1234567890{character}b"
    assert mask_arn(arn) == "arn:aws:kms:***:***:key/1234***90?b"


def test_mask_key_id_replaces_bidi_override():
    assert mask_key_id("\u202e234abcd-12ab-34cd-56ef-1234567890ab") == "?234***90ab"


@pytest.mark.parametrize("alias", [
    f"{ACCOUNT_ARN_PREFIX}alias/aws-advanced-python-wrapper/integration-tests",
    "alias/application-data-key",
    "ALIAS/application-data-key",
    f"{ACCOUNT_ARN_PREFIX}alias/key",
])
def test_mask_arn_masks_alias_whole(alias):
    assert mask_arn(alias) == "arn:aws:kms:***:***:alias/***"


def test_kms_error_summary_cut_at_200_characters():
    assert mask_error_text("x" * 200) == "x" * 200
    assert mask_error_text("x" * 500) == "x" * 197 + "..."


def test_kms_error_text_masks_url_user_info():
    text = 'Could not connect to the endpoint URL: "https://admin:pa@ss@kms.example.com:4566/"'
    assert mask_error_text(text) == 'Could not connect to the endpoint URL: "https://***@kms.example.com:4566/"'


def test_mask_error_text_masks_arns_then_replaces_control_characters():
    text = f"{ACCOUNT_ARN_PREFIX}key/1234abcd-12ab-34cd-56ef-1234567890ab is disabled.\nforged line"
    assert mask_error_text(text) == "arn:aws:kms:***:***:key/1234***90ab is disabled.?forged line"


def test_mask_error_text_masks_user_info_before_replacing_control_characters():
    assert mask_error_text("https://admin\x00:secret@kms.example.com/") == "https://***@kms.example.com/"


@pytest.mark.parametrize("text, masked", [
    ("aws_secret_access_key=MARK-1 user=postgres", "aws_secret_access_key=*** user=postgres"),
    ("Error: password=MARK-1 for user=postgres", "Error: password=*** for user=postgres"),
    ('Could not connect to "https://kms.example.com/?a=1&token=MARK-1"',
     'Could not connect to "https://kms.example.com/?a=1&token=***'),
    ("key=MARK-1 KeyId=1234 keys=1", "key=*** KeyId=1234 keys=1"),
    ("a=b=password=MARK-1=", "a=b=password=***"),
    ("password= user=postgres", "password= user=postgres"),
    ('connect failed: password="MARK-1 x" host=db', "connect failed: password=*** host=db"),
    ("password='MARK-1' host=db", "password=*** host=db"),
    ("api_key=MARK-1 refused", "api_key=*** refused"),
    ("password=MA&RK-1 x", "password=*** x"),
    ("password=MA\xa0RK-1 x", "password=*** x"),
], ids=["secret-name", "password", "url-parameter", "key", "after-other-pairs", "empty-value", "quoted-double",
        "quoted-single", "name-ending-in-key", "ampersand-in-value", "nbsp-in-value"])
def test_mask_error_text_masks_secret_pair_values(text, masked):
    assert mask_error_text(text) == masked
