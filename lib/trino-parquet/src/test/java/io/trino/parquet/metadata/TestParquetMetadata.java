/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.parquet.metadata;

import com.google.common.collect.ImmutableList;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import org.apache.parquet.format.ConvertedType;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.LogicalType;
import org.apache.parquet.format.MicroSeconds;
import org.apache.parquet.format.NanoSeconds;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.StringType;
import org.apache.parquet.format.TimeUnit;
import org.apache.parquet.format.TimestampType;
import org.apache.parquet.format.Type;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.NANOS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.enumType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.assertj.core.api.Assertions.assertThat;

public class TestParquetMetadata
{
    @Test
    public void testLogicalTypeWithoutConvertedType()
            throws Exception
    {
        SchemaElement element = primitive("timestamp", Type.INT64)
                .setLogicalType(LogicalType.TIMESTAMP(new TimestampType(true, TimeUnit.NANOS(new NanoSeconds()))));

        assertThat(readPrimitiveType(element).getLogicalTypeAnnotation()).isEqualTo(timestampType(true, NANOS));
    }

    @Test
    public void testConvertedTypeWithoutLogicalType()
            throws Exception
    {
        SchemaElement element = primitive("string", Type.BYTE_ARRAY)
                .setConverted_type(ConvertedType.UTF8);

        assertThat(readPrimitiveType(element).getLogicalTypeAnnotation()).isEqualTo(stringType());
    }

    @Test
    public void testLogicalTypeUsedWhenConvertedTypeMatches()
            throws Exception
    {
        // The converted type cannot express that a timestamp is not adjusted to UTC
        SchemaElement element = primitive("timestamp", Type.INT64)
                .setLogicalType(LogicalType.TIMESTAMP(new TimestampType(false, TimeUnit.MICROS(new MicroSeconds()))))
                .setConverted_type(ConvertedType.TIMESTAMP_MICROS);

        assertThat(readPrimitiveType(element).getLogicalTypeAnnotation()).isEqualTo(timestampType(false, MICROS));
    }

    @Test
    public void testConvertedTypeUsedWhenLogicalTypeDiffers()
            throws Exception
    {
        SchemaElement element = primitive("string", Type.BYTE_ARRAY)
                .setLogicalType(LogicalType.STRING(new StringType()))
                .setConverted_type(ConvertedType.ENUM);

        assertThat(readPrimitiveType(element).getLogicalTypeAnnotation()).isEqualTo(enumType());

        // A logical type without a converted type equivalent differs from every converted type
        element = primitive("timestamp", Type.INT64)
                .setLogicalType(LogicalType.TIMESTAMP(new TimestampType(false, TimeUnit.NANOS(new NanoSeconds()))))
                .setConverted_type(ConvertedType.TIMESTAMP_MICROS);

        assertThat(readPrimitiveType(element).getLogicalTypeAnnotation()).isEqualTo(timestampType(true, MICROS));
    }

    private static SchemaElement primitive(String name, Type type)
    {
        return new SchemaElement(name)
                .setType(type)
                .setRepetition_type(FieldRepetitionType.OPTIONAL);
    }

    private static PrimitiveType readPrimitiveType(SchemaElement element)
            throws ParquetCorruptionException
    {
        SchemaElement root = new SchemaElement("root").setNum_children(1);
        FileMetaData fileMetaData = new FileMetaData(1, ImmutableList.of(root, element), 0, ImmutableList.of());
        ParquetMetadata parquetMetadata = new ParquetMetadata(fileMetaData, new ParquetDataSourceId("test"), Optional.empty());
        return parquetMetadata.getFileMetaData().getSchema().getType(element.getName()).asPrimitiveType();
    }
}
