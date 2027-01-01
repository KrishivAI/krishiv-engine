// SPDX-License-Identifier: Apache-2.0
package org.apache.iceberg.encryption;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.OutputFileFactory;

/**
 * The key service of tests/scripts/gen_iceberg_encryption_fixtures.py, and the steps of it that Spark SQL has no
 * statement for. It lives in Iceberg's package for StandardEncryptionManager's test clock and StandardKeyMetadata.
 *
 * <p>A key is wrapped as {@code nonce || ciphertext || tag} of AES-GCM with the master key's id as additional data.
 * Test keys only: the master key {@code k16} (or {@code k32}) is its id padded with '0' to 16 (or 32) bytes.
 */
public class IcebergTestKms implements KeyManagementClient {
  private static final int NONCE = 12;

  /** The bytes of the master key {@code id}; its last two characters are its length. */
  public static byte[] master(String id) {
    if (!id.equals("k16") && !id.equals("k32")) {
      throw new IllegalArgumentException("no such test key: " + id);
    }
    byte[] key = new byte[Integer.parseInt(id.substring(1))];
    Arrays.fill(key, (byte) '0');
    byte[] name = id.getBytes(StandardCharsets.UTF_8);
    System.arraycopy(name, 0, key, 0, name.length);
    return key;
  }

  private static byte[] gcm(int mode, String id, byte[] nonce, byte[] in, int offset) {
    try {
      Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
      cipher.init(mode, new SecretKeySpec(master(id), "AES"), new GCMParameterSpec(128, nonce));
      cipher.updateAAD(id.getBytes(StandardCharsets.UTF_8));
      return cipher.doFinal(in, offset, in.length - offset);
    } catch (java.security.GeneralSecurityException e) {
      throw new IllegalStateException("the key was not wrapped with " + id, e);
    }
  }

  private static byte[] bytes(ByteBuffer buffer) {
    byte[] out = new byte[buffer.remaining()];
    buffer.duplicate().get(out);
    return out;
  }

  @Override
  public void initialize(Map<String, String> properties) {}

  @Override
  public ByteBuffer wrapKey(ByteBuffer key, String id) {
    byte[] nonce = new byte[NONCE];
    new SecureRandom().nextBytes(nonce);
    byte[] sealed = gcm(Cipher.ENCRYPT_MODE, id, nonce, bytes(key), 0);
    return ByteBuffer.allocate(NONCE + sealed.length).put(nonce).put(sealed).flip();
  }

  @Override
  public ByteBuffer unwrapKey(ByteBuffer wrapped, String id) {
    byte[] in = bytes(wrapped);
    return ByteBuffer.wrap(gcm(Cipher.DECRYPT_MODE, id, Arrays.copyOf(in, NONCE), in, NONCE));
  }

  /** Deletes the files whose rows all have {@code id}, with the clock of the table's keys {@code days} ahead. */
  public static void deleteLater(Table table, long id, long days) {
    TableOperations ops = ((HasTableOperations) table).operations();
    StandardEncryptionManager later = (StandardEncryptionManager) ops.encryption();
    later.setTestTimeShift(days * 24 * 3600 * 1000);
    // The operations make a new manager at each refresh, which would lose the clock: this one stays.
    TableOperations shifted =
        (TableOperations)
            Proxy.newProxyInstance(
                IcebergTestKms.class.getClassLoader(),
                new Class<?>[] {TableOperations.class},
                (proxy, method, args) -> {
                  if (method.getName().equals("encryption")) {
                    return later;
                  }
                  try {
                    return method.invoke(ops, args);
                  } catch (InvocationTargetException e) {
                    throw e.getCause();
                  }
                });
    new BaseTable(shifted, table.name()).newDelete().deleteFromRowFilter(Expressions.equal("id", id)).commit();
  }

  /** Commits an equality delete file for {@code id}. */
  public static void equalityDelete(Table table, long id) throws java.io.IOException {
    Schema key = table.schema().select("id");
    int[] fields = {table.schema().findField("id").fieldId()};
    EqualityDeleteWriter<Record> writer =
        new GenericFileWriterFactory.Builder(table)
            .equalityFieldIds(fields)
            .equalityDeleteRowSchema(key)
            .build()
            .newEqualityDeleteWriter(output(table), table.spec(), null);
    try (writer) {
      Record row = GenericRecord.create(key);
      row.setField("id", id);
      writer.write(row);
    }
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
  }

  /** Commits a position delete file (not a deletion vector) for the first row of {@code path}. */
  public static void positionDelete(Table table, String path) throws java.io.IOException {
    PositionDeleteWriter<Record> writer =
        new GenericFileWriterFactory.Builder(table)
            .build()
            .newPositionDeleteWriter(output(table), table.spec(), null);
    try (writer) {
      writer.write(PositionDelete.<Record>create().set(path, 0L));
    }
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
  }

  private static EncryptedOutputFile output(Table table) {
    return OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PARQUET).build().newOutputFile();
  }

  /** One line per manifest list, manifest, data and delete file: kind, path, key, AAD prefix, recorded length. */
  public static List<String> files(Table table) {
    List<String> out = new ArrayList<>();
    for (Snapshot snapshot : table.snapshots()) {
      out.add(String.join("|", "manifest-list", snapshot.manifestListLocation(), "", "", ""));
      for (ManifestFile manifest : snapshot.allManifests(table.io())) {
        out.add(line("manifest", manifest.path(), manifest.keyMetadata()));
      }
      for (DataFile file : snapshot.addedDataFiles(table.io())) {
        out.add(line("data", file.location(), file.keyMetadata()));
      }
      for (DeleteFile file : snapshot.addedDeleteFiles(table.io())) {
        out.add(line(file.content().name().toLowerCase(), file.location(), file.keyMetadata()));
      }
    }
    return out;
  }

  private static String line(String kind, String path, ByteBuffer metadata) {
    if (metadata == null) {
      return String.join("|", kind, path, "", "", "");
    }
    StandardKeyMetadata parsed = StandardKeyMetadata.parse(metadata.duplicate());
    HexFormat hex = HexFormat.of();
    String length = parsed.fileLength() == null ? "" : parsed.fileLength().toString();
    return String.join(
        "|", kind, path, hex.formatHex(bytes(parsed.encryptionKey())), hex.formatHex(bytes(parsed.aadPrefix())), length);
  }

  /** {@code plain} as an AGS1 stream under {@code key} and {@code aad}. */
  public static byte[] stream(byte[] plain, byte[] key, byte[] aad) throws java.io.IOException {
    java.io.File file = java.io.File.createTempFile("ags1", null);
    file.delete();
    AesGcmOutputFile out =
        new AesGcmOutputFile(org.apache.iceberg.Files.localOutput(file), key, aad);
    try (var stream = out.create()) {
      stream.write(plain);
    }
    byte[] sealed = java.nio.file.Files.readAllBytes(file.toPath());
    file.delete();
    return sealed;
  }
}
