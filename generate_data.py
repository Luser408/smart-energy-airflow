import pandas as pd
import numpy as np

def generate_energy_data(num_days=365):
    """Generates synthetic time-series data for a smart energy platform with detailed energy flow."""
    # Using 'h' for hourly frequency
    dates = pd.date_range(start="2024-01-01", periods=num_days * 24, freq="h")
    df = pd.DataFrame(index=dates)

    # --- Simulate Core Variables ---
    hour_of_day = df.index.hour
    day_of_year = df.index.dayofyear

    # 1. Solar Production (internal, not a final column)
    solar_base = 25 * np.sin(2 * np.pi * (hour_of_day - 6) / 24)
    solar_base = np.clip(solar_base, 0, None)
    solar_noise = np.random.normal(0, 1.5, len(df))
    solar_production = np.clip(solar_base + solar_noise, 0, 30)

    # 2. Home Consumption (internal, not a final column)
    home_consumption_base = 3 * np.clip(np.sin(2 * np.pi * (hour_of_day - 18) / 24) + 1, 0.5, 2.0)
    home_consumption_noise = np.random.normal(0, 0.5, len(df))
    home_consumption = np.clip(home_consumption_base + home_consumption_noise, 1, 5)

    # 3. Battery State (internal, tracked hourly)
    battery_capacity = 50
    battery_soc = np.zeros(len(df))
    battery_soc[0] = battery_capacity * 0.5  # Start with 50% charge
    
    # --- Calculate Energy Flow Columns ---
    df['solar_to_battery_current'] = 0.0
    df['solar_to_home'] = 0.0
    df['battery_production'] = 0.0
    df['grid'] = 0.0

    for i in range(1, len(df)):
        # Available solar power
        solar_power = solar_production[i]
        
        # Power needed by the home
        home_need = home_consumption[i]

        # 1. Priority: Solar to Home
        if solar_power >= home_need:
            df.loc[df.index[i], 'solar_to_home'] = home_need
            solar_surplus = solar_power - home_need
        else:
            df.loc[df.index[i], 'solar_to_home'] = solar_power
            solar_surplus = 0

        # 2. Priority: Solar to Battery
        battery_space = battery_capacity - battery_soc[i-1]
        charge_rate = min(solar_surplus, battery_space)
        df.loc[df.index[i], 'solar_to_battery_current'] = charge_rate
        battery_soc[i] = battery_soc[i-1] + charge_rate

        # 3. Priority: Battery to Home
        remaining_need = home_need - df.loc[df.index[i], 'solar_to_home']
        if remaining_need > 0:
            discharge_rate = min(remaining_need, battery_soc[i])
            df.loc[df.index[i], 'battery_production'] = discharge_rate
            battery_soc[i] -= discharge_rate
            remaining_need -= discharge_rate
        else:
            df.loc[df.index[i], 'battery_production'] = 0

        # 4. Final: Grid to Home
        if remaining_need > 0:
            df.loc[df.index[i], 'grid'] = remaining_need
            
    # --- Add Weather Columns ---
    df['temperature'] = 15 + 10 * np.sin(2 * np.pi * (day_of_year / 365)) + np.random.normal(0, 3, len(df))
    df['cloud_cover'] = np.random.randint(0, 101, len(df))
    
    # Clean up and reset index
    df = df.reset_index(names=['timestamp'])
    return df

if __name__ == '__main__':
    data = generate_energy_data()
    data.to_csv('raw_energy_data.csv', index=False)
    print("Successfully generated 'raw_energy_data.csv' with", len(data), "rows and new columns.")