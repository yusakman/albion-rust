use std::collections::BTreeMap;

use crate::model::PhotonError;
use crate::model::Value;

const TYPE_UNKNOWN: u8 = 0;
const TYPE_BOOLEAN: u8 = 2;
const TYPE_BYTE: u8 = 3;
const TYPE_SHORT: u8 = 4;
const TYPE_FLOAT: u8 = 5;
const TYPE_DOUBLE: u8 = 6;
const TYPE_STRING: u8 = 7;
const TYPE_NULL: u8 = 8;
const TYPE_COMPRESSED_INT: u8 = 9;
const TYPE_COMPRESSED_LONG: u8 = 10;
const TYPE_INT1: u8 = 11;
const TYPE_INT1_NEG: u8 = 12;
const TYPE_INT2: u8 = 13;
const TYPE_INT2_NEG: u8 = 14;
const TYPE_LONG1: u8 = 15;
const TYPE_LONG1_NEG: u8 = 16;
const TYPE_LONG2: u8 = 17;
const TYPE_LONG2_NEG: u8 = 18;
const TYPE_CUSTOM: u8 = 19;
const TYPE_DICTIONARY: u8 = 20;
const TYPE_HASHTABLE: u8 = 21;
const TYPE_OBJECT_ARRAY: u8 = 23;
const TYPE_OPERATION_REQUEST: u8 = 24;
const TYPE_OPERATION_RESPONSE: u8 = 25;
const TYPE_EVENT_DATA: u8 = 26;
const TYPE_BOOL_FALSE: u8 = 27;
const TYPE_BOOL_TRUE: u8 = 28;
const TYPE_SHORT_ZERO: u8 = 29;
const TYPE_INT_ZERO: u8 = 30;
const TYPE_LONG_ZERO: u8 = 31;
const TYPE_FLOAT_ZERO: u8 = 32;
const TYPE_DOUBLE_ZERO: u8 = 33;
const TYPE_BYTE_ZERO: u8 = 34;
const TYPE_ARRAY: u8 = 0x40;
const TYPE_CUSTOM_SLIM_BASE: u8 = 0x80;

const MAX_STRING_LENGTH: usize = 8 << 20;
const MAX_COLLECTION_LENGTH: usize = 1 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reader<'a> {
    data: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    #[must_use]
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, offset: 0 }
    }

    #[must_use]
    pub fn position(&self) -> usize {
        self.offset
    }

    #[must_use]
    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.offset)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.offset >= self.data.len()
    }

    pub fn read_u8(&mut self) -> Result<u8, PhotonError> {
        let value = self.read_exact(1)?[0];
        Ok(value)
    }

    pub fn read_i16_le(&mut self) -> Result<i16, PhotonError> {
        let bytes = self.read_exact(2)?;
        Ok(i16::from_le_bytes([bytes[0], bytes[1]]))
    }

    pub fn read_u16_le(&mut self) -> Result<u16, PhotonError> {
        let bytes = self.read_exact(2)?;
        Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
    }

    pub fn read_u32_le(&mut self) -> Result<u32, PhotonError> {
        let bytes = self.read_exact(4)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub fn read_i32_be(&mut self) -> Result<i32, PhotonError> {
        let bytes = self.read_exact(4)?;
        Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub fn read_u32_be(&mut self) -> Result<u32, PhotonError> {
        let bytes = self.read_exact(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub fn read_u64_le(&mut self) -> Result<u64, PhotonError> {
        let bytes = self.read_exact(8)?;
        Ok(u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    fn read_exact(&mut self, count: usize) -> Result<&'a [u8], PhotonError> {
        if self.remaining() < count {
            return Err(PhotonError::Truncated {
                offset: self.offset,
                needed: count,
                available: self.remaining(),
            });
        }
        let start = self.offset;
        self.offset += count;
        Ok(&self.data[start..self.offset])
    }

    fn read_compressed_u32(&mut self) -> Result<u32, PhotonError> {
        let mut value = 0u32;
        let mut shift = 0u32;
        loop {
            let start = self.offset;
            let byte = self.read_u8()?;
            if shift >= 32 {
                return Err(PhotonError::InvalidVarint { offset: start });
            }
            value |= u32::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    fn read_compressed_u64(&mut self) -> Result<u64, PhotonError> {
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            let start = self.offset;
            let byte = self.read_u8()?;
            if shift >= 64 {
                return Err(PhotonError::InvalidVarint { offset: start });
            }
            value |= u64::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    pub fn read_compressed_i32(&mut self) -> Result<i32, PhotonError> {
        let unsigned = self.read_compressed_u32()?;
        Ok((unsigned >> 1) as i32 ^ -((unsigned & 1) as i32))
    }

    pub fn read_compressed_i64(&mut self) -> Result<i64, PhotonError> {
        let unsigned = self.read_compressed_u64()?;
        Ok((unsigned >> 1) as i64 ^ -((unsigned & 1) as i64))
    }

    pub fn read_string(&mut self) -> Result<String, PhotonError> {
        let length = self.read_count(MAX_STRING_LENGTH)?;
        let bytes = self.read_exact(length)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| PhotonError::InvalidStringLength {
            offset: self.offset.saturating_sub(length),
            length,
        })
    }

    pub fn read_count(&mut self, maximum: usize) -> Result<usize, PhotonError> {
        let start = self.offset;
        let count = self.read_compressed_u32()? as usize;
        if count > maximum {
            return Err(PhotonError::InvalidCollectionLength {
                offset: start,
                length: count,
            });
        }
        Ok(count)
    }

    pub fn read_bytes(&mut self, count: usize) -> Result<&'a [u8], PhotonError> {
        self.read_exact(count)
    }

    pub fn read_parameter_table(&mut self) -> Result<BTreeMap<u8, Value>, PhotonError> {
        if self.is_empty() {
            return Ok(BTreeMap::new());
        }
        let count = self.read_count(MAX_COLLECTION_LENGTH)?;
        let mut params = BTreeMap::new();
        for _ in 0..count {
            let key = self.read_u8()?;
            let type_code = self.read_u8()?;
            let value = self.deserialize(type_code)?;
            params.insert(key, value);
        }
        Ok(params)
    }

    pub fn deserialize(&mut self, type_code: u8) -> Result<Value, PhotonError> {
        if type_code >= TYPE_CUSTOM_SLIM_BASE {
            return self.deserialize_custom(type_code);
        }
        match type_code {
            TYPE_UNKNOWN | TYPE_NULL => Ok(Value::Null),
            TYPE_BOOLEAN => Ok(Value::Bool(self.read_u8()? != 0)),
            TYPE_BYTE => Ok(Value::Byte(self.read_u8()?)),
            TYPE_SHORT => Ok(Value::Int16(self.read_i16_le()?)),
            TYPE_FLOAT => Ok(Value::Float32(f32::from_bits(self.read_u32_le()?))),
            TYPE_DOUBLE => Ok(Value::Float64(f64::from_bits(self.read_u64_le()?))),
            TYPE_STRING => Ok(Value::String(self.read_string()?)),
            TYPE_COMPRESSED_INT => Ok(Value::Int32(self.read_compressed_i32()?)),
            TYPE_COMPRESSED_LONG => Ok(Value::Int64(self.read_compressed_i64()?)),
            TYPE_INT1 => Ok(Value::Int32(i32::from(self.read_u8()?))),
            TYPE_INT1_NEG => Ok(Value::Int32(-i32::from(self.read_u8()?))),
            TYPE_INT2 => Ok(Value::Int32(i32::from(self.read_u16_le()?))),
            TYPE_INT2_NEG => Ok(Value::Int32(-i32::from(self.read_u16_le()?))),
            TYPE_LONG1 => Ok(Value::Int64(i64::from(self.read_u8()?))),
            TYPE_LONG1_NEG => Ok(Value::Int64(-i64::from(self.read_u8()?))),
            TYPE_LONG2 => Ok(Value::Int64(i64::from(self.read_u16_le()?))),
            TYPE_LONG2_NEG => Ok(Value::Int64(-i64::from(self.read_u16_le()?))),
            TYPE_CUSTOM => self.deserialize_custom(0),
            TYPE_DICTIONARY | TYPE_HASHTABLE => self.deserialize_dictionary(),
            TYPE_OBJECT_ARRAY => self.deserialize_object_array(),
            TYPE_OPERATION_REQUEST => self.deserialize_operation_request_inner(),
            TYPE_OPERATION_RESPONSE => self.deserialize_operation_response_inner(),
            TYPE_EVENT_DATA => self.deserialize_event_data_inner(),
            TYPE_BOOL_FALSE => Ok(Value::Bool(false)),
            TYPE_BOOL_TRUE => Ok(Value::Bool(true)),
            TYPE_SHORT_ZERO => Ok(Value::Int16(0)),
            TYPE_INT_ZERO => Ok(Value::Int32(0)),
            TYPE_LONG_ZERO => Ok(Value::Int64(0)),
            TYPE_FLOAT_ZERO => Ok(Value::Float32(0.0)),
            TYPE_DOUBLE_ZERO => Ok(Value::Float64(0.0)),
            TYPE_BYTE_ZERO => Ok(Value::Byte(0)),
            TYPE_ARRAY => self.deserialize_nested_array(),
            other if other & TYPE_ARRAY == TYPE_ARRAY => {
                self.deserialize_typed_array(other & !TYPE_ARRAY)
            }
            _ => Err(PhotonError::UnknownType {
                type_code,
                offset: self.offset.saturating_sub(1),
            }),
        }
    }

    fn deserialize_typed_array(&mut self, element_type: u8) -> Result<Value, PhotonError> {
        let size = self.read_count(MAX_COLLECTION_LENGTH)?;
        match element_type {
            TYPE_BOOLEAN => {
                let packed_len = size.div_ceil(8);
                let packed = self.read_bytes(packed_len)?;
                let mut values = Vec::with_capacity(size);
                for index in 0..size {
                    values.push((packed[index / 8] & (1 << (index % 8))) != 0);
                }
                Ok(Value::BoolArray(values))
            }
            TYPE_BYTE => Ok(Value::ByteArray(self.read_bytes(size)?.to_vec())),
            TYPE_SHORT => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.read_i16_le()?);
                }
                Ok(Value::Int16Array(values))
            }
            TYPE_FLOAT => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(f32::from_bits(self.read_u32_le()?));
                }
                Ok(Value::Float32Array(values))
            }
            TYPE_DOUBLE => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(f64::from_bits(self.read_u64_le()?));
                }
                Ok(Value::Float64Array(values))
            }
            TYPE_STRING => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.read_string()?);
                }
                Ok(Value::StringArray(values))
            }
            TYPE_CUSTOM => {
                let custom_id = self.read_u8()?;
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.deserialize_custom_payload(custom_id)?);
                }
                Ok(Value::Array(values))
            }
            TYPE_DICTIONARY => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.deserialize_dictionary()?);
                }
                Ok(Value::Array(values))
            }
            TYPE_HASHTABLE => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.deserialize_dictionary()?);
                }
                Ok(Value::Array(values))
            }
            TYPE_COMPRESSED_INT => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.read_compressed_i32()?);
                }
                Ok(Value::Array(values.into_iter().map(Value::Int32).collect()))
            }
            TYPE_COMPRESSED_LONG => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.read_compressed_i64()?);
                }
                Ok(Value::Array(values.into_iter().map(Value::Int64).collect()))
            }
            other => {
                let mut values = Vec::with_capacity(size);
                for _ in 0..size {
                    values.push(self.deserialize(other)?);
                }
                Ok(Value::Array(values))
            }
        }
    }

    fn deserialize_nested_array(&mut self) -> Result<Value, PhotonError> {
        let size = self.read_count(MAX_COLLECTION_LENGTH)?;
        let type_code = self.read_u8()?;
        let mut values = Vec::with_capacity(size);
        for _ in 0..size {
            values.push(self.deserialize(type_code)?);
        }
        Ok(Value::Array(values))
    }

    fn deserialize_object_array(&mut self) -> Result<Value, PhotonError> {
        let size = self.read_count(MAX_COLLECTION_LENGTH)?;
        let mut values = Vec::with_capacity(size);
        for _ in 0..size {
            let type_code = self.read_u8()?;
            values.push(self.deserialize(type_code)?);
        }
        Ok(Value::Array(values))
    }

    fn deserialize_dictionary(&mut self) -> Result<Value, PhotonError> {
        let key_type = self.read_u8()?;
        let value_type = self.read_u8()?;
        let count = self.read_count(MAX_COLLECTION_LENGTH)?;
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let actual_key_type = if key_type == 0 {
                self.read_u8()?
            } else {
                key_type
            };
            let actual_value_type = if value_type == 0 {
                self.read_u8()?
            } else {
                value_type
            };
            let key = self.deserialize(actual_key_type)?;
            let value = self.deserialize(actual_value_type)?;
            entries.push((key, value));
        }
        Ok(Value::Dictionary(entries))
    }

    fn deserialize_custom(&mut self, type_code: u8) -> Result<Value, PhotonError> {
        let custom_id = if type_code >= TYPE_CUSTOM_SLIM_BASE {
            type_code & 0x7F
        } else {
            self.read_u8()?
        };
        self.deserialize_custom_payload(custom_id)
    }

    fn deserialize_custom_payload(&mut self, custom_id: u8) -> Result<Value, PhotonError> {
        let size = self.read_count(MAX_COLLECTION_LENGTH)?;
        let data = self.read_bytes(size)?.to_vec();
        Ok(Value::Custom { custom_id, data })
    }

    fn deserialize_operation_request_inner(&mut self) -> Result<Value, PhotonError> {
        let operation_code = self.read_u8()?;
        let params = self.read_parameter_table()?;
        Ok(Value::OperationRequest {
            operation_code,
            params,
        })
    }

    fn deserialize_operation_response_inner(&mut self) -> Result<Value, PhotonError> {
        let operation_code = self.read_u8()?;
        let return_code = self.read_i16_le()?;
        let debug_message = if self.is_empty() {
            String::new()
        } else {
            let type_code = self.read_u8()?;
            match self.deserialize(type_code)? {
                Value::String(value) => value,
                _ => String::new(),
            }
        };
        let params = self.read_parameter_table()?;
        Ok(Value::OperationResponse {
            operation_code,
            return_code,
            debug_message,
            params,
        })
    }

    fn deserialize_event_data_inner(&mut self) -> Result<Value, PhotonError> {
        let code = self.read_u8()?;
        let params = self.read_parameter_table()?;
        Ok(Value::EventData { code, params })
    }
}

pub fn deserialize_parameter_table(data: &[u8]) -> Result<BTreeMap<u8, Value>, PhotonError> {
    Reader::new(data).read_parameter_table()
}

pub fn deserialize_value(data: &[u8], type_code: u8) -> Result<Value, PhotonError> {
    Reader::new(data).deserialize(type_code)
}
