from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, BooleanType, ArrayType, MapType

def create_structtype_from_dict(data_dict):
    """
    Generates a PySpark StructType object from a Python dictionary.
    This function infers basic types and handles nested dictionaries and lists.
    """
    fields = []
    for key, value in data_dict.items():
        if isinstance(value, dict):
            # Nested dictionary, create a nested StructType
            nested_struct = create_structtype_from_dict(value)
            fields.append(StructField(key, nested_struct, True))
        elif isinstance(value, list):
            if value: # If the list is not empty, infer element type
                first_element = value[0]
                if isinstance(first_element, dict):
                    # List of dictionaries, create ArrayType of StructType
                    element_type = create_structtype_from_dict(first_element)
                elif isinstance(first_element, str):
                    element_type = StringType()
                elif isinstance(first_element, int):
                    element_type = IntegerType()
                elif isinstance(first_element, float):
                    element_type = DoubleType()
                elif isinstance(first_element, bool):
                    element_type = BooleanType()
                else:
                    # Default to StringType if type cannot be inferred
                    element_type = StringType()
            else: # Empty list, default to ArrayType of StringType
                element_type = StringType()
            fields.append(StructField(key, ArrayType(element_type), True))
        elif isinstance(value, str):
            fields.append(StructField(key, StringType(), True))
        elif isinstance(value, int):
            fields.append(StructField(key, IntegerType(), True))
        elif isinstance(value, float):
            fields.append(StructField(key, DoubleType(), True))
        elif isinstance(value, bool):
            fields.append(StructField(key, BooleanType(), True))
        else:
            # Default to StringType for unknown types
            fields.append(StructField(key, StringType(), True))

    return StructType(fields)

# Example usage:
python_dict = {
    "name": "Alice",
    "age": 30,
    "is_student": False,
    "grades": [90, 85, 92],
    "address": {
        "street": "123 Main St",
        "city": "Anytown"
    },
    "metadata": {
        "tags": ["spark", "python"],
        "version": 1.0
    }
}

schema = create_structtype_from_dict(python_dict)
print(schema)
