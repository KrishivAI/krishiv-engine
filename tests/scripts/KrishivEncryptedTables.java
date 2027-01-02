// SPDX-License-Identifier: Apache-2.0
package org.apache.iceberg.encryption;

import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseMetastoreCatalog;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;

/**
 * A read-only catalog over the encrypted tables Krishiv wrote (tests/scripts/iceberg_encryption_readback.sh): table
 * {@code db.x} is {@code <warehouse>/x/last.metadata.json}. Iceberg 1.12.0 sets encryption up in its Hive catalog only;
 * this one does the same with the same classes, StandardEncryptionManager and EncryptingFileIO, over IcebergTestKms.
 */
public class KrishivEncryptedTables extends BaseMetastoreCatalog {
  private String name;
  private String warehouse;

  @Override
  public void initialize(String catalogName, Map<String, String> properties) {
    this.name = catalogName;
    this.warehouse = properties.get("warehouse");
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  protected TableOperations newTableOps(TableIdentifier table) {
    return new Operations(warehouse + "/" + table.name() + "/last.metadata.json");
  }

  @Override
  protected String defaultWarehouseLocation(TableIdentifier table) {
    throw new UnsupportedOperationException("read only");
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    return List.of();
  }

  @Override
  public boolean dropTable(TableIdentifier table, boolean purge) {
    throw new UnsupportedOperationException("read only");
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    throw new UnsupportedOperationException("read only");
  }

  private static class Operations implements TableOperations {
    private final TableMetadata metadata;
    private final EncryptionManager encryption;
    private final FileIO io;

    Operations(String location) {
      FileIO files = new HadoopFileIO(new Configuration());
      this.metadata = TableMetadataParser.read(files, location);
      this.encryption =
          EncryptionUtil.createEncryptionManager(
              metadata.encryptionKeys(), metadata.properties(), new IcebergTestKms());
      if (!(encryption instanceof StandardEncryptionManager)) {
        throw new IllegalStateException("not an encrypted table: " + location);
      }
      this.io = EncryptingFileIO.combine(files, encryption);
    }

    @Override
    public TableMetadata current() {
      return metadata;
    }

    @Override
    public TableMetadata refresh() {
      return metadata;
    }

    @Override
    public void commit(TableMetadata base, TableMetadata changed) {
      throw new UnsupportedOperationException("read only");
    }

    @Override
    public FileIO io() {
      return io;
    }

    @Override
    public EncryptionManager encryption() {
      return encryption;
    }

    @Override
    public String metadataFileLocation(String file) {
      return metadata.location() + "/metadata/" + file;
    }

    @Override
    public LocationProvider locationProvider() {
      return LocationProviders.locationsFor(metadata.location(), metadata.properties());
    }
  }
}
