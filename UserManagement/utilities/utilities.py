import re

def validate_credential_input_full(data, bypass_pwd_validation = False):
    errors = {}
    email_pattern = r"^[\w\.-]+@[\w\.-]+\.\w+$"
    pwd_pattern = r"^(?=.*[a-z])(?=.*[A-Z])(?=.*\d)(?=.*[\W_]).{9,}$"

    # Validate email
    email = data.get('username')
    if email != None:
        email = email.strip()
        if not re.fullmatch(email_pattern, email):
            errors['email'] = "Invalid email format."

    # Validate password
    if not bypass_pwd_validation:
        pwd = data.get('password')
        if pwd != None:
            if not re.fullmatch(pwd_pattern, pwd):
                errors['pwd'] = ("Password must be > 8 characters and include uppercase, "
                                "lowercase, number, and special character.")
            
    return errors

def validate_input_partial(data):
    """
    Validates user input data based on the following rules:
    
    - data['name']: 
        - Must be ≤ 50 characters
        - Trimmed of leading/trailing whitespace
        - No numbers or special characters (symbols)
    
    - data['surname']: 
        - Must be ≤ 50 characters
        - Trimmed of leading/trailing whitespace
        - No numbers or special characters (symbols)
    
    - data['email']: 
        - Must follow standard email format
    
    - data['role']: 
        - Must be one of: 'Admin', 'Owner', 'User'
    
    - data['pwd']: 
        - Must be > 8 characters
        - Must contain at least one uppercase letter, one lowercase letter, one digit, and one special character
        - Whitespace is allowed
    
    Returns:
        A dictionary of validation errors. If empty, all inputs are valid.
    """
    
    errors = {}

    # Helper regex patterns
    name_pattern = r"^[A-Za-z\s]{1,50}$"
    email_pattern = r"^[\w\.-]+@[\w\.-]+\.\w+$"
    pwd_pattern = r"^(?=.*[a-z])(?=.*[A-Z])(?=.*\d)(?=.*[\W_]).{9,}$"
    allowed_roles = {"Admin", "Owner", "User"}

    # Validate name
    name = data.get('name')
    if name != None:
        name = name.strip()
        if (len(name) > 50) or (len(name) < 1) or (not re.fullmatch(name_pattern, name)):
            errors['name'] = "Name must be ≤ 50 characters, no numbers/symbols, and trimmed."

    # Validate surname
    surname = data.get('surname')
    if surname != None:
        surname = surname.strip()
        if len(surname) > 50 or not re.fullmatch(name_pattern, surname):
            errors['surname'] = "Surname must be ≤ 50 characters, no numbers/symbols, and trimmed."

    # Validate email
    email = data.get('email')
    if email != None:
        email = email.strip()
        if not re.fullmatch(email_pattern, email):
            errors['email'] = "Invalid email format."

    # Validate role
    role = data.get('role')
    if role != None:
        role = role.strip()
        if role not in allowed_roles:
            errors['role'] = f"Role must be one of {', '.join(allowed_roles)}."

    # Validate password
    pwd = data.get('pwd')
    if pwd != None:
        if not re.fullmatch(pwd_pattern, pwd):
            errors['pwd'] = ("Password must be > 8 characters and include uppercase, "
                            "lowercase, number, and special character.")

    return errors

def validate_input_full(data):
    """
    Validates user input data based on the following rules:
    
    - data['name']: 
        - Must be ≤ 50 characters
        - Trimmed of leading/trailing whitespace
        - No numbers or special characters (symbols)
    
    - data['surname']: 
        - Must be ≤ 50 characters
        - Trimmed of leading/trailing whitespace
        - No numbers or special characters (symbols)
    
    - data['email']: 
        - Must follow standard email format
    
    - data['role']: 
        - Must be one of: 'Admin', 'Owner', 'User'
    
    - data['pwd']: 
        - Must be > 8 characters
        - Must contain at least one uppercase letter, one lowercase letter, one digit, and one special character
        - Whitespace is allowed
    
    Returns:
        A dictionary of validation errors. If empty, all inputs are valid.
    """

    errors = {}

    # Helper regex patterns
    name_pattern = r"^[A-Za-z\s]{1,50}$"
    email_pattern = r"^[\w\.-]+@[\w\.-]+\.\w+$"
    pwd_pattern = r"^(?=.*[a-z])(?=.*[A-Z])(?=.*\d)(?=.*[\W_]).{9,}$"
    allowed_roles = {"Admin", "Owner", "User"}

    # Validate name
    name = data.get('name', '').strip()
    if (len(name) > 50) or (len(name) < 1) or (not re.fullmatch(name_pattern, name)):
        errors['name'] = "Name must be ≤ 50 characters, no numbers/symbols, and trimmed."

    # Validate surname
    surname = data.get('surname', '').strip()
    if len(surname) > 50 or not re.fullmatch(name_pattern, surname):
        errors['surname'] = "Surname must be ≤ 50 characters, no numbers/symbols, and trimmed."

    # Validate email
    email = data.get('email', '').strip()
    if not re.fullmatch(email_pattern, email):
        errors['email'] = "Invalid email format."

    # Validate role
    role = data.get('role', '')
    if role not in allowed_roles:
        errors['role'] = f"Role must be one of {', '.join(allowed_roles)}."

    # Validate password
    pwd = data.get('pwd', '')
    if not re.fullmatch(pwd_pattern, pwd):
        errors['pwd'] = ("Password must be > 8 characters and include uppercase, "
                         "lowercase, number, and special character.")

    return errors
