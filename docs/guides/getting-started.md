# Getting Started

This guide provides installation instructions and a quick tour of the main features of spindle-token.

## Installation

Spindle-token is a cross-platform python library built on top of [PySpark](https://spark.apache.org/docs/latest/api/python/index.html). It has been validated with the following Spark runtimes:

- Python: 3.10+
- PySpark: Spark 3.5.x through 4.1.x

The latest stable release of spindle-token can be installed from [PyPI](https://pypi.org/project/spindle-token/) into your active Python environment using `pip`.

```
pip install "spindle-token[spark]"
```

If you only need the pure-Python helpers such as version inspection or key
generation, you can install the base package with `pip install spindle-token`.
Spark-backed tokenization and transcrypt APIs require the `spark` extra.

If your dependency scanner reports warnings about `oci` or `pyOpenSSL`, those are not
direct runtime dependencies of spindle-token. In normal Spark usage, they usually come
from other packages in the environment and do not affect spindle-token unless your own
code imports them.

On Databricks serverless notebooks and jobs, use the base package only when you
do not need the Spark-backed API surface. Databricks manages the Spark Connect
environment there and warns against installing PySpark or packages that depend
on it.

You can also build spindle-token from source using [Poetry](https://python-poetry.org/). The source code is hosted [on Github](https://github.com/spindle-health/spindle-token). Checkout the commit you wish to build and run  `poetry build` in the project's root.

## Encryption Keys

Tokenization is a specific use case of cryptography and relies on encryption keys. Spindle-token users are expected to provision and manage their own encryption keys.

There are 3 kinds of encryption keys that play different roles. OPPRL v3 uses post-quantum ML-KEM-1024 key pairs; OPPRL v1/v2 use RSA key pairs.

  1. Your private key - Used to transcrypt incoming data and derive a symmetric encryption key used to tokenize PII. **This key must never be shared or accessed by untrusted parties.**
  2. Your public key - The public key counterpart to your private key. This key will be shared with trusted parties that will be sending you tokenized data.
  3. Trusted partner public keys - A collection of public keys from the various trusted parties that you will be sending tokenized to.

### Configuring Encryption Keys

Organization's often manage encryption keys using a secrets manager, such as [AWS Secrets Manger](https://aws.amazon.com/secrets-manager/), [HashiCorp Vault](https://www.hashicorp.com/en/products/vault), [Databricks Secrets Manger](https://docs.databricks.com/aws/en/security/secrets/), and [EnvKey](https://www.envkey.com/). It is recommended that spindle-token users adopt a secrets manager in order to control which principals have access to encryption keys.

To help encourage users to not hard-code encryption keys in their source code, spindle-token will default to reading encryption keys from environment variables. Most secrets managers support the pattern of injecting secrets as ephemeral environment variables and the use of an `.env` file on developer workstations allow for easy local development. For v1/v2, set `SPINDLE_TOKEN_PRIVATE_KEY` to the private RSA key in PEM format. For v3, set it to the base64-encoded ML-KEM-1024 private seed, as described below.

In some cases, it may be appropriate to explicitly pass the private keys as arguments to the relevant spindle-token functions. For example, if your organization's secret manager encourages programmatic access at runtime or if you are overriding the encryption key during testing. Spindle-token functions support the explicit passing of encryption keys as `bytes` but it is highly recommended that users do not hardcode encryption keys into source code or put PEM files with production encryption keys into version control.

This guide assumes that your private key is set via the `SPINDLE_TOKEN_PRIVATE_KEY` environment variable. For information about passing the private key as an explicit argument, see the spindle-token [API](../api.md) documentation.

Public keys don't need to be managed as secrets. For v1/v2, specify the recipient RSA public key in PEM format with `SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY`; for v3, set it to the base64-encoded raw ML-KEM-1024 public key. Either key can also be passed to spindle-token functions as bytes.

### Generating New Keys

New deployments should use OPPRL v3, which uses the post-quantum ML-KEM key encapsulation mechanism instead of RSA. Use OPPRL v2 RSA keys only for data you still exchange with partners who have not migrated. `generate_keys()` defaults to ML-KEM and returns a `tuple` of 2 `bytes` values: the private key, which you must keep secret, and the public key, which you share with the parties you will receive data from.

The code examples in this guide have a tab for each OPPRL version. Pick a version on any example and every example switches with it.

=== "OPPRL v3"

    ```python
    from spindle_token import generate_keys

    private_seed, public_key = generate_keys()  # Same as generate_keys("ml-kem")
    ```

    ML-KEM keys are raw bytes, not PEM: the private key is a 64-byte seed and the public key is 1,568 bytes. Pass these byte values directly to the tokenization and transcryption functions. If you use the environment variables instead, set `SPINDLE_TOKEN_PRIVATE_KEY` to the base64-encoded seed and `SPINDLE_TOKEN_RECIPIENT_PUBLIC_KEY` to the base64-encoded public key. Line-wrapped base64, such as the default output of the `base64` command, is accepted. You can also write a key pair to files from the command line with `spindle-token keygen private.key public.key`.

=== "OPPRL v2"

    ```python
    from spindle_token import generate_keys

    private, public = generate_keys("rsa")  # Or generate_pem_keys(key_size=...)

    print(private.decode())
    # -----BEGIN PRIVATE KEY-----
    # ... [ Base64-encoded private key ] ...
    # -----END PRIVATE KEY-----

    print(public.decode())
    # -----BEGIN PUBLIC KEY-----
    # ... [ Base64-encoded public key ] ...
    # -----END PUBLIC KEY-----
    ```

    OPPRL v1 and v2 use RSA keys in the [PEM](https://en.wikipedia.org/wiki/Privacy-Enhanced_Mail) encoding. Private keys should use the [PKCS #8](https://en.wikipedia.org/wiki/PKCS_8) format and public keys should be formatted as [SubjectPublicKeyInfo](https://www.rfc-editor.org/rfc/rfc5280#section-4.1). It is recommended to use a key size of 2048 bits. You can also generate these keys with tools like [`openssl`](https://www.openssl.org/), or from the command line with `spindle-token keygen --algorithm rsa private.pem public.pem`. You can decode these keys into strings of text (using UTF-8) or write them into a `.pem` file for later use.

Process v3 tokens separately from tokens of other protocol versions. Their key formats differ and their tokens do not match.

## Tokenization

Tokenization refers to the process of replacing PII with encrypted tokens using a one-way cryptographic function. Spindle-token implements the OPPRL tokenization protocol, which performs a standard set of PII normalizations and transformations such that records pertaining to the same subject are more likely to receive the same token despite minor differences in PII representation across records. According to the OPPRL protocol, the normalized PII is then hashed using SHA512 and encrypted with a symmetric encryption based on a secret key derived from your private key. In the event that the private encryption key of one party is compromised, there risk to all other parties is mitigated by the fact that everyone's tokens are encrypted with a different key.

To demonstrate the tokenization process, we will use a dataset of 5 records shown below. Each record is assigned a `label` that corresponds to the true identity of the subject.

```python
pii = spark.createDataFrame(
    [
        (1, "Jonas", "Salk", "male", "1914-10-28"),
        (1, "jonas", "salk", "M", "1914-10-28"),
        (2, "Elizabeth", "Blackwell", "F", "1821-02-03"),
        (3, "Edward", "Jenner", "m", "1749-05-17"),
        (4, "Alexander", "Fleming", "M", "1881-08-06"),
    ],
    ("label", "first_name", "last_name", "gender", "birth_date")
)
pii.show()
# +-----+----------+---------+------+----------+
# |label|first_name|last_name|gender|birth_date|
# +-----+----------+---------+------+----------+
# |    1|     Jonas|     Salk|  male|1914-10-28|
# |    1|     jonas|     salk|     M|1914-10-28|
# |    2| Elizabeth|Blackwell|     F|1821-02-03|
# |    3|    Edward|   Jenner|     m|1749-05-17|
# |    4| Alexander|  Fleming|     M|1881-08-06|
# +-----+----------+---------+------+----------+
```

To perform tokenization, call the `tokenize` function and pass it the PII `DataFrame`, a column mapping, a collection of specifications for token you want to generate, and the private key.

=== "OPPRL v3"

    ```python
    from spindle_token import tokenize
    from spindle_token.opprl import OpprlV3

    tokens = tokenize(
        pii,
        col_mapping={
            OpprlV3.first_name: "first_name",
            OpprlV3.last_name: "last_name",
            OpprlV3.gender: "gender",
            OpprlV3.birth_date: "birth_date",
        },
        tokens=[OpprlV3.token1, OpprlV3.token2, OpprlV3.token3],
    ).drop("first_name", "last_name", "gender", "birth_date")
    # +-----+--------------------+--------------------+--------------------+
    # |label|     opprl_token_1v3|     opprl_token_2v3|     opprl_token_3v3|
    # +-----+--------------------+--------------------+--------------------+
    # |    1|...|...|...|
    # |    1|...|...|...|
    # |    2|...|...|...|
    # |    3|...|...|...|
    # |    4|...|...|...|
    # +-----+--------------------+--------------------+--------------------+
    ```

=== "OPPRL v2"

    ```python
    from spindle_token import tokenize
    from spindle_token.opprl import OpprlV2

    tokens = tokenize(
        pii,
        col_mapping={
            OpprlV2.first_name: "first_name",
            OpprlV2.last_name: "last_name",
            OpprlV2.gender: "gender",
            OpprlV2.birth_date: "birth_date",
        },
        tokens=[OpprlV2.token1, OpprlV2.token2, OpprlV2.token3],
    ).drop("first_name", "last_name", "gender", "birth_date")
    # +-----+--------------------+--------------------+--------------------+
    # |label|     opprl_token_1v2|     opprl_token_2v2|     opprl_token_3v2|
    # +-----+--------------------+--------------------+--------------------+
    # |    1|...|...|...|
    # |    1|...|...|...|
    # |    2|...|...|...|
    # |    3|...|...|...|
    # |    4|...|...|...|
    # +-----+--------------------+--------------------+--------------------+
    ```

For OPPRL tokens, the column names used for token columns are the OPPRL token names. See the OPPRL protocol for more information on understanding the token name format.

Notice that both records with `label = 1` received the same pair of tokens despite slight representation differences in the original PII.

The `col_mapping` argument is a dictionary that maps standard OPPRL attributes -- logical types of PII fields -- to the corresponding column names from the `pii` DataFrame. This tells spindle-health how to normalize and enhance the values found in each column. For example, the `OpprlV3.first_name` object will apply the name cleaning rules of version 3 of the OPPRL protocol to the values found in the `first_name` column, and `OpprlV2.first_name` applies those of version 2. Spindle-token will also use this mapping to determine how to derive other PII attributes (such as first initial, soundex, and metaphone encodings) used to construct some tokens.

The `tokens` argument is collection of OPPRL token specifications. Each token specification denotes a PII fields to jointly hash and encrypt to create a token. This guide uses three of the 13 token specifications that every OPPRL version (v1, v2 and v3) defines, described below:

| Token | Fields to jointly encrypt |
|-|-|
| `token1` | `first_initial`, `last_name`, `gender`, `birth_date` |
| `token2` | `first_soundex`, `last_soundex`, `gender`, `birth_date` |
| `token3` | `first_metaphone`, `last_metaphone`, `gender`, `birth_date` |

> :bulb: **Why multiple tokens?**
>
> Each use case has a different tolerance for false positive and false negative matches. By producing multiple tokens for each record using PII attributes, each user can customize their match logic to trade-off between different kinds of match errors. Linking records that match on _any_ token will result in fewer false negatives, and linking records that match _all_ tokens will result in fewer false positives. User can design their own match strategies by using subsets of tokens.

New integrations should use OPPRL v3, the post-quantum version of the protocol. `OpprlV2` and `OpprlV1` remain available, and their tokens are unchanged. v3 tokens do not match v1/v2 tokens. See [Migrating from OPPRL v2 to v3](./migrating-to-v3.md) before switching existing datasets.

## Transcryption and Ephemeral Tokens

New code should use `transcrypt_out` and `transcrypt_in`. The previous
`transcode_out` and `transcode_in` names remain available as deprecated
compatibility aliases.

Tokens generated by a given private key can be transcrypted into tokens that match those of another private key through a "transcryption" protocol. This process is most commonly done in the context of data sharing.

Transcryption is performed when a user wants to share tokenized data with another party. The sender and recipient each have a corresponding transcrypt function that must be invoked to ensure safe transfer of data between trusted parties. The sender transcrypts their tokens into "ephemeral tokens" that are specific to the transaction. In other words, the ephemeral tokens do not match the sender's data, the recipients data, or any prior ephemeral token from any _any_ transactions between _any_ sender and recipient.

Furthermore, records from the same dataset that have identical PII will be assigned unique ephemeral tokens. This destroys the utility of the tokens until the recipient performs the reverse transcryption process using their private key. This is beneficial in the event that a third party gains access to the dataset during transfer (eg. if transcrypted datasets are delivered over an insecure connection) because records pertaining to the same subject cannot be associated with each other.

### Sender

Spindle-token provides the `transcrypt_out` function in for the sender to call on their tokenized datasets. In the following code snippet, notice the 2 records pertaining to the same subject (`label = 1`) no longer have identical tokens. The `tokens_to_send` DataFrame can safely be written files or a database and delivered to the recipient.

=== "OPPRL v3"

    ```python
    from spindle_token import transcrypt_out
    from spindle_token.opprl import OpprlV3

    tokens_to_send = transcrypt_out(
        tokens,
        tokens=(OpprlV3.token1, OpprlV3.token2, OpprlV3.token3),
        recipient_public_key=partner_public_key,  # The recipient's raw ML-KEM public key bytes
    )
    tokens_to_send.show()
    # +-----+--------------------+--------------------+--------------------+
    # |label|     opprl_token_1v3|     opprl_token_2v3|     opprl_token_3v3|
    # +-----+--------------------+--------------------+--------------------+
    # |    1|...|...|...|
    # |    1|...|...|...|
    # |    2|...|...|...|
    # |    3|...|...|...|
    # |    4|...|...|...|
    # +-----+--------------------+--------------------+--------------------+
    ```

=== "OPPRL v2"

    ```python
    from spindle_token import transcrypt_out
    from spindle_token.opprl import OpprlV2

    tokens_to_send = transcrypt_out(
        tokens,
        tokens=(OpprlV2.token1, OpprlV2.token2, OpprlV2.token3),
        recipient_public_key=partner_public_key,  # The recipient's RSA public key, PEM bytes
    )
    tokens_to_send.show()
    # +-----+--------------------+--------------------+--------------------+
    # |label|     opprl_token_1v2|     opprl_token_2v2|     opprl_token_3v2|
    # +-----+--------------------+--------------------+--------------------+
    # |    1|...|...|...|
    # |    1|...|...|...|
    # |    2|...|...|...|
    # |    3|...|...|...|
    # |    4|...|...|...|
    # +-----+--------------------+--------------------+--------------------+
    ```

The `tokens` argument is a iterable collection containing the token specifications of the tokens to transcrypt. It is expected that the input DataFrame has columns with the same name as the `name` attribute of the token specification. For example, `OpprlV3.token3.name` is `opprl_token_3v3` (and `OpprlV2.token3.name` is `opprl_token_3v2`) and therefore the DataFrame must contain a column with that name. See the OPPRL protocol for more information on understanding the token name format.

The `recipient_public_key` argument is the public key provided by the intended recipient.

### Recipient

The `transcrypt_in` function provides the transcryption process for the recipient. It is called on a dataset produced by the sender using `transcrypt_out` to convert ephemeral tokens into normal tokens that will match other tokenized datasets maintained by the recipient, including prior datasets delivered from the same sender.

Notice that the first 2 records pertaining to the same subject (label = 1) have identical tokens again, but do these tokens are not the same as the original tokens because they are encrypted with the scheme for the recipient.

=== "OPPRL v3"

    ```python
    from spindle_token import transcrypt_in
    from spindle_token.opprl import OpprlV3

    tokens_received = transcrypt_in(
        tokens_to_send,
        tokens=(OpprlV3.token1, OpprlV3.token2, OpprlV3.token3),
    )
    tokens_received.show()
    # +-----+--------------------+--------------------+--------------------+
    # |label|     opprl_token_1v3|     opprl_token_2v3|     opprl_token_3v3|
    # +-----+--------------------+--------------------+--------------------+
    # |    1|...|...|...|
    # |    1|...|...|...|
    # |    2|...|...|...|
    # |    3|...|...|...|
    # |    4|...|...|...|
    # +-----+--------------------+--------------------+--------------------+
    ```

=== "OPPRL v2"

    ```python
    from spindle_token import transcrypt_in
    from spindle_token.opprl import OpprlV2

    tokens_received = transcrypt_in(
        tokens_to_send,
        tokens=(OpprlV2.token1, OpprlV2.token2, OpprlV2.token3),
    )
    tokens_received.show()
    # +-----+--------------------+--------------------+--------------------+
    # |label|     opprl_token_1v2|     opprl_token_2v2|     opprl_token_3v2|
    # +-----+--------------------+--------------------+--------------------+
    # |    1|...|...|...|
    # |    1|...|...|...|
    # |    2|...|...|...|
    # |    3|...|...|...|
    # |    4|...|...|...|
    # +-----+--------------------+--------------------+--------------------+
    ```

As with `transcrypt_out`, the `tokens` argument is a iterable collection containing the token specifications of the tokens to transcrypt. The input DataFrame is expected to include columns with names matching the  `.name` of each token specification.

## Deployment

Spindle-token is a Python library that uses PySpark to parallelize and distribute the tokenization and transcrypt workloads. Your application that uses spindle-token can be submitted to any compatible Spark cluster, or use a connection to a remote spark cluster. Otherwise, spindle-health will start a local Spark process that uses the resources of the host machine.

For more information about different modes of deployment, see the official Spark documentation.

- [Submitting Applications to a Spark cluster](https://spark.apache.org/docs/latest/submitting-applications.html)
- [Spark Connect](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [Spark Standalone Mode](https://spark.apache.org/docs/latest/spark-standalone.html)

## Next Steps

- Reference the full [API](../api.md)
- Learn more about using spindle-token and extending it's functionality from the advanced user guides:
    - [Using spindle-token on Databricks](./databricks.ipynb)
    - [Migrating from OPPRL v2 to v3](./migrating-to-v3.md)
    - [Defining custom token specifications](./custom-tokens.md)
