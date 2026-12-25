// SPDX-License-Identifier: Apache-2.0
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.crypto.keytools.KeyToolkit;
import org.apache.parquet.crypto.keytools.KmsClient;

/** The KMS of tests/scripts/parquet_encryption_exchange.py: the master key `k` is `k` padded with zeros to 16 bytes. */
public class ParquetTestKms implements KmsClient {
  private static byte[] master(String id) {
    byte[] key = new byte[16];
    Arrays.fill(key, (byte) '0');
    byte[] name = id.getBytes(StandardCharsets.UTF_8);
    System.arraycopy(name, 0, key, 0, name.length);
    return key;
  }

  @Override
  public void initialize(Configuration conf, String instanceId, String instanceUrl, String token) {}

  @Override
  public String wrapKey(byte[] key, String masterId) {
    return KeyToolkit.encryptKeyLocally(key, master(masterId), masterId.getBytes(StandardCharsets.UTF_8));
  }

  @Override
  public byte[] unwrapKey(String wrapped, String masterId) {
    return KeyToolkit.decryptKeyLocally(wrapped, master(masterId), masterId.getBytes(StandardCharsets.UTF_8));
  }
}
