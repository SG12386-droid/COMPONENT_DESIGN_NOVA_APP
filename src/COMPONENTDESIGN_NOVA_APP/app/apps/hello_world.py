import streamlit as st
import pandas as pd
import os
 
st.set_page_config(layout="wide")
test_variable = os.environ["TEST_VARIABLE"]
 
st.header(f"Hello world!!! ({test_variable})")
 




