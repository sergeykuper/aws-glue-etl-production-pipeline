import datetime
import os
import pandas as pd 
import numpy as np 
import argparse

class FAKE_DATA:

    def __init__(self, data_output_url, supplemental_output_url, data_rows=100):
        self.data_output_url = data_output_url
        self.supplemental_output_url = supplemental_output_url
        self.data = None
        self.supplemental = None
        self.data_rows = data_rows

    def generate_data(self, save_output = True) -> pd.DataFrame:
        first_names = [
            "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda",
            "David", "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica",
            "Thomas", "Sarah", "Christopher", "Karen", "Charles", "Lisa", "Daniel", "Nancy",'Joe'
        ]
        family_names = [
            "Smith", "Johnson", "Williams", "Brown", "Jones",
            "Garcia", "Miller", "Davis", "Rodriguez", "Martinez",
            "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson",
            "Thomas", "Taylor", "Moore", "Jackson", "Martin",
            "Lee", "Thompson", "White", "Harris", "Clark"
        ]

        countries = ['US','FR','UY','IL','CG']
        responses = ['Accepted',*['Declined']*5]

        customers = []

        for i in range(1,self.data_rows+1):

            offers_len = np.random.randint(3,6)
            responses_slice = np.random.choice(responses[:offers_len], size=offers_len, replace=False)
            offers = [{'offer_id':i,'amount':np.random.randint(1,self.data_rows),'response':str(responses_slice[i])} for i in range(0,offers_len)]

            generated_line = \
            {   
                'application_id':f'A{i:03d}',
                'application_date':datetime.date(np.random.randint(2023,2025),np.random.randint(1,12),np.random.randint(1,28)).strftime('%Y-%m-%d'),
                'Variable_01': np.random.random() ,
                'Variable_02': f'"{np.round(np.random.random(),4)}"',
                'Variable_03': np.random.randint(0,1000),
                'customer_details':[
                    {'First_Name':str(np.random.choice(first_names)),
                    'Last_Name':str(np.random.choice(family_names)),
                    'DOB':datetime.date(np.random.randint(1950,2002),np.random.randint(1,12),np.random.randint(1,28)).strftime('%Y-%m-%d'),
                    'Country':str(np.random.choice(countries))}],
                'offers':offers
            }
            customers.append(generated_line)
        self.data = pd.DataFrame(customers)
        self.data.loc[np.random.randint(0,self.data.shape[0], size=int(self.data.shape[0]*0.12)),'application_date'] = '0001-01-01'

        if save_output:
            self.data.to_csv(os.path.join(self.data_output_url,'data.csv'),index=False)

        return self.data
    
    def generate_supplemental(self, save_output = True):
        supplemental_shape =int(self.data_rows*0.7)
        supplemental_dict = {
            'application_id':np.random.choice(self.data.application_id.values,size=supplemental_shape, replace=False),
            'Variable_04':np.random.random(size=supplemental_shape),
            'Variable_05':np.random.choice(['\\\\N',*[i for i in 'ABC']],replace=True,size=supplemental_shape)
        }
        self.supplemental =  pd.DataFrame(supplemental_dict)
        if save_output:
            self.supplemental.to_csv(os.path.join(self.supplemental_output_url,'supplemental.csv'),index=False)

        return self.supplemental

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument("-d", "--data_output_url")
    parser.add_argument("-s", "--supplemental_output_url")
    args = parser.parse_args()
    fake_data = FAKE_DATA(data_output_url=args.data_output_url,supplemental_output_url=args.supplemental_output_url)
    fake_data.generate_data()
    fake_data.generate_supplemental()

