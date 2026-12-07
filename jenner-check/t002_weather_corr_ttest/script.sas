* Sample of the December 2016 file (Dec 1-4, rows 2-97 of HoChiMinhCity_PM2.5_2016_12_MTD.csv) read inline instead of PROC IMPORT*;
data HCMC_2016_12;
  infile datalines dsd truncover;
  length Site $16 Parameter $16 Date__LT_ $19 AQI_Category 8 Conc__Unit $5 Duration $4 QC_Name $5;
  input Site $ Parameter $ Date__LT_ $ Year Month Day Hour AQI AQI_Category _24_hr__Midpoint_Avg__Conc_ Raw_Conc_ Conc__Unit $ Duration $ QC_Name $;
datalines;
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 01:00 AM,2016,12,01,01,89,2,30.0,52.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 02:00 AM,2016,12,01,02,87,2,29.1,42.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 03:00 AM,2016,12,01,03,85,2,28.5,29.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 04:00 AM,2016,12,01,04,84,2,27.7,29.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 05:00 AM,2016,12,01,05,84,2,27.6,18.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 06:00 AM,2016,12,01,06,83,2,27.5,24.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 07:00 AM,2016,12,01,07,83,2,27.2,24.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 08:00 AM,2016,12,01,08,83,2,27.2,39.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 09:00 AM,2016,12,01,09,83,2,27.3,64.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 10:00 AM,2016,12,01,10,83,2,27.2,27.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 11:00 AM,2016,12,01,11,81,2,26.6,27.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 12:00 PM,2016,12,01,12,80,2,26.0,37.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 01:00 PM,2016,12,01,13,77,2,24.7,34.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 02:00 PM,2016,12,01,14,74,2,23.0,19.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 03:00 PM,2016,12,01,15,71,2,21.7,17.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 04:00 PM,2016,12,01,16,71,2,21.4,10.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 05:00 PM,2016,12,01,17,73,2,22.4,12.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 06:00 PM,2016,12,01,18,73,2,22.5,11.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 07:00 PM,2016,12,01,19,72,2,22.3,15.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 08:00 PM,2016,12,01,20,72,2,22.2,17.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 09:00 PM,2016,12,01,21,71,2,21.7,17.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 10:00 PM,2016,12,01,22,69,2,20.7,11.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-01 11:00 PM,2016,12,01,23,71,2,21.7,9.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 12:00 AM,2016,12,02,00,72,2,22.2,10.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 01:00 AM,2016,12,02,01,72,2,22.1,10.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 02:00 AM,2016,12,02,02,72,2,22.0,13.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 03:00 AM,2016,12,02,03,73,2,22.5,20.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 04:00 AM,2016,12,02,04,75,2,23.7,53.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 05:00 AM,2016,12,02,05,79,2,25.5,22.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 06:00 AM,2016,12,02,06,83,2,27.2,18.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 07:00 AM,2016,12,02,07,85,2,28.3,23.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 08:00 AM,2016,12,02,08,86,2,28.9,27.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 09:00 AM,2016,12,02,09,89,2,30.1,38.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 10:00 AM,2016,12,02,10,92,2,31.8,51.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 11:00 AM,2016,12,02,11,97,2,34.1,40.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 12:00 PM,2016,12,02,12,104,3,36.7,34.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 01:00 PM,2016,12,02,13,111,3,39.5,32.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 02:00 PM,2016,12,02,14,117,3,42.2,30.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 03:00 PM,2016,12,02,15,123,3,44.5,46.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 04:00 PM,2016,12,02,16,129,3,46.7,53.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 05:00 PM,2016,12,02,17,128,3,46.5,54.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 06:00 PM,2016,12,02,18,128,3,46.6,38.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 07:00 PM,2016,12,02,19,128,3,46.5,28.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 08:00 PM,2016,12,02,20,127,3,46.2,47.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 09:00 PM,2016,12,02,21,127,3,46.0,57.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 10:00 PM,2016,12,02,22,128,3,46.4,67.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-02 11:00 PM,2016,12,02,23,127,3,46.0,72.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 12:00 AM,2016,12,03,00,126,3,45.7,76.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 01:00 AM,2016,12,03,01,125,3,45.1,76.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 02:00 AM,2016,12,03,02,123,3,44.6,67.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 03:00 AM,2016,12,03,03,121,3,43.8,73.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 04:00 AM,2016,12,03,04,118,3,42.5,49.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 05:00 AM,2016,12,03,05,114,3,40.8,24.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 06:00 AM,2016,12,03,06,110,3,39.1,15.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 07:00 AM,2016,12,03,07,108,3,38.3,16.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 08:00 AM,2016,12,03,08,107,3,38.1,23.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 09:00 AM,2016,12,03,09,105,3,37.1,47.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 10:00 AM,2016,12,03,10,102,3,36.0,41.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 11:00 AM,2016,12,03,11,97,2,34.0,32.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 12:00 PM,2016,12,03,12,92,2,31.4,20.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 01:00 PM,2016,12,03,13,87,2,29.2,20.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 02:00 PM,2016,12,03,14,83,2,27.3,12.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 03:00 PM,2016,12,03,15,82,2,27.0,13.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 04:00 PM,2016,12,03,16,82,2,26.7,13.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 05:00 PM,2016,12,03,17,84,2,27.6,14.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 06:00 PM,2016,12,03,18,87,2,29.1,19.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 07:00 PM,2016,12,03,19,90,2,30.8,22.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 08:00 PM,2016,12,03,20,97,2,33.9,23.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 09:00 PM,2016,12,03,21,102,3,36.1,31.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 10:00 PM,2016,12,03,22,104,3,36.7,19.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-03 11:00 PM,2016,12,03,23,104,3,36.8,10.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 12:00 AM,2016,12,04,00,106,3,37.5,23.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 01:00 AM,2016,12,04,01,106,3,37.6,31.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 02:00 AM,2016,12,04,02,107,3,38.0,59.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 03:00 AM,2016,12,04,03,109,3,38.7,66.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 04:00 AM,2016,12,04,04,110,3,39.1,70.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 05:00 AM,2016,12,04,05,110,3,39.2,60.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 06:00 AM,2016,12,04,06,111,3,39.5,57.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 07:00 AM,2016,12,04,07,111,3,39.6,89.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 08:00 AM,2016,12,04,08,111,3,39.5,76.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 09:00 AM,2016,12,04,09,111,3,39.5,61.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 10:00 AM,2016,12,04,10,110,3,39.0,45.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 11:00 AM,2016,12,04,11,109,3,38.8,47.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 12:00 PM,2016,12,04,12,111,3,39.5,23.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 01:00 PM,2016,12,04,13,112,3,39.9,30.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 02:00 PM,2016,12,04,14,112,3,39.8,28.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 03:00 PM,2016,12,04,15,110,3,39.0,23.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 04:00 PM,2016,12,04,16,106,3,37.5,15.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 05:00 PM,2016,12,04,17,102,3,36.1,21.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 06:00 PM,2016,12,04,18,100,2,35.3,22.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 07:00 PM,2016,12,04,19,102,3,35.9,20.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 08:00 PM,2016,12,04,20,99,2,34.7,22.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 09:00 PM,2016,12,04,21,95,2,33.2,20.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 10:00 PM,2016,12,04,22,93,2,32.2,15.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-04 11:00 PM,2016,12,04,23,92,2,31.4,27.0,UG/M3,1 Hr,Valid
Ho Chi Minh City,PM2.5 - Principal,2016-12-05 12:00 AM,2016,12,05,00,90,2,30.5,31.0,UG/M3,1 Hr,Valid
;
run;

* Sample of the weather file (Dec 1-4, 2016) read inline instead of PROC IMPORT*;
data HCMC_ALLWEATHER_MERGED;
  infile datalines dsd truncover;
  length Atm_Pressure_sealevel $1 Total_rainfall_snowmelt $1;
  input Day Month Year Avg_Temp Max_Temp Min_Temp Atm_Pressure_sealevel $ Avg_Relative_Humidity Total_rainfall_snowmelt $ Avg_Visibility Avg_Windspeed Max_Windspeed;
datalines;
1,12,2016,26.4,31,24,-,85,-,8.7,8,27.8
2,12,2016,26.4,30,24,-,89,-,8.5,5.2,14.8
3,12,2016,27.8,32,25,-,77,0,9.3,8.7,18.3
4,12,2016,27.7,32,24,-,79,0,9.3,6.5,14.8
;
run;

* deleting 985 raw conc values*;

data hcmc_2016_12;
set hcmc_2016_12;
if raw_conc_ >900 then  raw_conc_=.;
if qc_name = 'Inval' then qc_name = '';
run;

* back filling values for raw_conc and treating qc_name*;
* sorting to make sure the values are in order*;

proc sort data=hcmc_2016_12;
by date__lt_;
run;

DATA hcmc_2016_12;
	SET hcmc_2016_12;
	RETAIN _Raw_Conc_;

	IF NOT MISSING(Raw_Conc_) THEN
		_Raw_Conc_=Raw_Conc_;
	ELSE
		Raw_Conc_=_Raw_Conc_;
	DROP _Raw_Conc_;
	RETAIN _YEAR;
	
	if qc_name ='' then qc_name ='Valid';
	run;
********************************************************************************************************************************;
	
* Deleting 24 hour mid point conc column and calculate now cast conc column*;

data hcmc_2016_12;
set hcmc_2016_12 (Drop= _24_hr__Midpoint_Avg__Conc_);
run;

data hcmc_2016_12;
	array conc{0:11} _temporary_;
	set hcmc_2016_12 ;
	by Date__LT_;
	conc{11}=conc{10};
	conc{10}=conc{9};
	conc{9}=conc{8};
	conc{8}=conc{7};
	conc{7}=conc{6};
	conc{6}=conc{5};
	conc{5}=conc{4};
	conc{4}=conc{3};
	conc{3}=conc{2};
	conc{2}=conc{1};
	conc{1}=conc{0};
	conc{0}=Raw_conc_;
	c_min=min(of conc{*});
	c_max=max(of conc{*});
	weight_factor=c_min/c_max;

	if weight_factor<0.5 then
		weight_factor=0.5;
	sum_product=0;
	weight_sum=0;

	do i=0 to 11;

		if conc{i}='.' then
			continue;
		sum_product=sum_product+conc{i}*(weight_factor**(i));
		weight_sum=weight_sum+(weight_factor**(i));
	end;
	NowCast_Conc_=sum_product/weight_sum;
	NowCast_Conc_=Round(NowCast_Conc_, 0.1);
	drop c_max c_min i weight_factor weight_sum sum_product;

run;
	
* Re calculating AQI values*;

DATA hcmc_2016_12;
	SET hcmc_2016_12;
	if (NowCast_Conc_>=0 and NowCast_Conc_<12.1) then
		AQI=round(((NowCast_Conc_-0)/(12))*(50-0)+0);

	if (NowCast_Conc_>=12.1 and NowCast_Conc_<35.5) then
		AQI=round(((NowCast_Conc_-12.1)/(35.4-12.1))*(100-51)+51);

	if (NowCast_Conc_>=35.5 and NowCast_Conc_<55.5) then
		AQI=round(((NowCast_Conc_-35.5)/(55.4-35.5))*(150-101)+101);

	if (NowCast_Conc_>=55.5 and NowCast_Conc_<150.5) then
		AQI=round(((NowCast_Conc_-55.5)/(150.4-55.5))*(200-151)+151);

	if (NowCast_Conc_>=150.5 and NowCast_Conc_<250.5) then
		AQI=round(((NowCast_Conc_-150.5)/(250.4-150.5))*(300-201)+201);

	if (NowCast_Conc_>=250.5 and NowCast_Conc_<350.5) then
		AQI=round(((NowCast_Conc_-250.5)/(350.4-250.5))*(400-301)+301);

	if (NowCast_Conc_>=350.5 and NowCast_Conc_<500.5) then
		AQI=round(((NowCast_Conc_-350.5)/(500.4-350.5))*(500-401)+0);
run;		
		
/* creating a new column Aqi_Category_Corrected*/;

DATA hcmc_2016_12;
	SET hcmc_2016_12;

	LENGTH AQI_Category_Corrected $30.;

	IF AQI_CATEGORY=1 THEN
		AQI_CATEGORY_CORRECTED='Good';

	IF AQI_CATEGORY=2 THEN
		AQI_CATEGORY_CORRECTED='Moderate';

	IF AQI_CATEGORY=3 THEN
		AQI_CATEGORY_CORRECTED='Unhealthy for Sensitive Groups';

	IF AQI_CATEGORY=4 THEN
		AQI_CATEGORY_CORRECTED='Unhealthy';

	IF AQI_CATEGORY=5 THEN
		AQI_CATEGORY_CORRECTED='Very Unhealthy';

	IF AQI_CATEGORY=6 THEN
		AQI_CATEGORY_CORRECTED='Hazarodus';
RUN;

/* Now removing old 'AQI_Category' column and renaming 'AQI_Category_Corrected' to 'AQI_Category'*/
DATA hcmc_2016_12 (DROP=AQI_Category);
	SET hcmc_2016_12;
RUN;

DATA hcmc_2016_12 (RENAME=(AQI_Category_Corrected=AQI_Category));
	SET hcmc_2016_12;

run;

********************************************************************************************************************************;
* one month of data in this sample, so the concatenation of the monthly datasets reduces to one*;
data HCMC_merged;
set hcmc_2016_12;
by date__lt_;
run;

* COnverting all invalid values to nan to treat*;
data hcmc_merged;
set hcmc_merged;
if Qc_name = "Inval" or qc_name = 'Missi' then
raw_conc_ = .;

if Qc_name = "Inval" or qc_name = 'Missi' then
NowCast_Conc_ = .;

if Qc_name = "Inval" or qc_name = 'Missi' then
AQI = .;

if Qc_name = "Inval" or qc_name = 'Missi' then
AQI_Category= '';

if AQI_Category = 'N/A' then AQI_Category = '';
run;

proc sort data=hcmc_merged;
by date__lt_;
run;

DATA hcmc_merged;
	SET hcmc_merged;
	RETAIN _Raw_Conc_;

	IF NOT MISSING(Raw_Conc_) THEN
		_Raw_Conc_=Raw_Conc_;
	ELSE
		Raw_Conc_=_Raw_Conc_;
	DROP _Raw_Conc_;
	RETAIN _YEAR;
	run;

data hcmc_merged;
	array conc{0:11} _temporary_;
	set hcmc_merged ;
	by Date__LT_;
	conc{11}=conc{10};
	conc{10}=conc{9};
	conc{9}=conc{8};
	conc{8}=conc{7};
	conc{7}=conc{6};
	conc{6}=conc{5};
	conc{5}=conc{4};
	conc{4}=conc{3};
	conc{3}=conc{2};
	conc{2}=conc{1};
	conc{1}=conc{0};
	conc{0}=Raw_conc_;
	c_min=min(of conc{*});
	c_max=max(of conc{*});
	weight_factor=c_min/c_max;

	if weight_factor<0.5 then
		weight_factor=0.5;
	sum_product=0;
	weight_sum=0;

	do i=0 to 11;

		if conc{i}='.' then
			continue;
		sum_product=sum_product+conc{i}*(weight_factor**(i));
		weight_sum=weight_sum+(weight_factor**(i));
	end;
	NowCast_Conc_=sum_product/weight_sum;
	NowCast_Conc_=Round(NowCast_Conc_, 0.1);
	drop c_max c_min i weight_factor weight_sum sum_product;

run;
	
* Re calculating AQI values*;

DATA hcmc_merged;
	SET hcmc_merged;
	if (NowCast_Conc_>=0 and NowCast_Conc_<12.1) then
		AQI=round(((NowCast_Conc_-0)/(12))*(50-0)+0);

	if (NowCast_Conc_>=12.1 and NowCast_Conc_<35.5) then
		AQI=round(((NowCast_Conc_-12.1)/(35.4-12.1))*(100-51)+51);

	if (NowCast_Conc_>=35.5 and NowCast_Conc_<55.5) then
		AQI=round(((NowCast_Conc_-35.5)/(55.4-35.5))*(150-101)+101);

	if (NowCast_Conc_>=55.5 and NowCast_Conc_<150.5) then
		AQI=round(((NowCast_Conc_-55.5)/(150.4-55.5))*(200-151)+151);

	if (NowCast_Conc_>=150.5 and NowCast_Conc_<250.5) then
		AQI=round(((NowCast_Conc_-150.5)/(250.4-150.5))*(300-201)+201);

	if (NowCast_Conc_>=250.5 and NowCast_Conc_<350.5) then
		AQI=round(((NowCast_Conc_-250.5)/(350.4-250.5))*(400-301)+301);

	if (NowCast_Conc_>=350.5 and NowCast_Conc_<500.5) then
		AQI=round(((NowCast_Conc_-350.5)/(500.4-350.5))*(500-401)+0);
run;		
		
/* creating a new column Aqi_Category_Corrected*/;

DATA hcmc_merged;
	SET hcmc_merged;

	IF AQI_CATEGORY='' THEN
		DO;

			IF AQI >=0 AND AQI <=50 THEN
				AQI_CATEGORY='Good';

			IF AQI >=51 AND AQI <=100 THEN
				AQI_CATEGORY='Moderate';

			IF AQI >=101 AND AQI <=150 THEN
				AQI_CATEGORY='Unhealthy for Sensitive Groups';

			IF AQI >=151 AND AQI <=200 THEN
				AQI_CATEGORY='Unhealthy';

			IF AQI >=201 AND AQI <=300 THEN
				AQI_CATEGORY='Very Unhealthy';

			IF AQI >=301 AND AQI <=500 THEN
				AQI_CATEGORY='Hazardous';
		END;		
RUN;
********************************************************************************************************************************;

* Since all wrong values have been treated, we can change 'Inval' and 'Missi' in QC_Name to 'Valid';

data hcmc_merged;
set hcmc_merged;

if qc_name='Inval' or qc_name ='Missi' then qc_Name = 'Valid';
run;

data hcmc_allweather_merged;
set hcmc_allweather_merged (drop= Atm_Pressure_sealevel Total_rainfall_snowmelt );
run;

* Make the previous air pollution data of HCMC city as daily by taking average values of day*;

PROC SQL; 
CREATE TABLE WORK.hcmc_merged_daily 
AS 
SELECT 
DISTINCT HCMC_MERGED.Site, HCMC_MERGED.Parameter, HCMC_MERGED.Year, HCMC_MERGED.Month, HCMC_MERGED.Day, AVG(HCMC_MERGED.AQI) 
AS AQI, AVG(HCMC_MERGED.Raw_Conc_) 
AS Raw_Conc_, HCMC_MERGED.Conc__Unit, HCMC_MERGED.Duration, HCMC_MERGED.QC_Name, AVG(HCMC_MERGED.NowCast_Conc_) 
AS NowCast_Conc_, MIN(HCMC_MERGED.AQI_Category) 
AS AQI_Category 
FROM WORK.HCMC_MERGED HCMC_MERGED 
GROUP BY HCMC_MERGED.Year, HCMC_MERGED.Month, HCMC_MERGED.Day; 
QUIT;

* Merging the pollution dataset with the new all weather dataset*;

proc sql;
create table HCMC_FULL_DATA as
select A.*, B.Avg_Temp, B.Max_Temp, B.Min_Temp, B.Avg_Relative_Humidity, B.Avg_Visibility, B.Avg_Windspeed, B.Max_Windspeed
from hcmc_merged_daily A, hcmc_allweather_merged B
where A.year=B.year and A.month=B.month and A.day=B.day
group by A.Year, A.Month, A.Day;
quit;

* Rounding off the high decimal values*;

data hcmc_full_data;
set hcmc_full_data;
aqi = round(aqi,1);
raw_conc_ = round(raw_conc_ ,0.1);
nowcast_conc_ = round(nowcast_conc_, 0.1);
run;

********************************************************************************************************************************;
********************************************************************************************************************************;
									* CORRELATION ANALYSIS WITH EXTERNAL DATASETS*
********************************************************************************************************************************;
********************************************************************************************************************************;
* 2.	Use external dataset and determine the correlation of temperature, atmospheric pressure, humidity, visibility,
and wind speed with the air pollution of HCMC city. Explain how air pollution impacts all other weather parameters.;

*Performing correlatoin analysis on the whole dataset to answer this question*;

proc sort data=WORK.HCMC_FULL_DATA out=Work.SortTempTableSorted;
	by Year;
run;

proc corr data=Work.SortTempTableSorted pearson spearman outp=work.Corr_stats 
		plots=matrix(histogram);
	var Raw_Conc_ AQI NowCast_Conc_ Avg_Temp Avg_Relative_Humidity Avg_Visibility 
		Avg_Windspeed;
	by Year;
run;

proc delete data=Work.SortTempTableSorted;
run;


* 1. H0 = There is no correlation between raw_conc and AQI in population			
	 Ha = There is correlation between raw_conc and AQI in population
	 		( sample correlation coefficient 'r' = 98.82%)*;
	 		
proc ttest data= hcmc_full_data h0=0 sides=2 alpha=0.05;
paired raw_conc_* AQI;
run;

* Result:
- P value less than 0.05 means that, we REJECT NULL HYPOTHESIS, we have correlation between raw_conc and AQI values in population
- t value = -78.84 implies we have very strong evidence in rejecting null hypothesis.
- As raw_conc increases, the AQI value also increases
********************************************************************************************************************************;

* 2. H0 = There is no correlation between raw_conc and NowCast_Conc_ in population			
	 Ha = There is correlation between raw_conc and NowCast_Conc_ in population
	 		( sample correlation coefficient 'r' = 99.8%)*;

proc ttest data= hcmc_full_data h0=0 sides=2 alpha=0.05;
paired raw_conc_* NowCast_Conc_;
run;

* Result:
- P value is 0.6072 = 60.72% means that, we ACCEPT NULL HYPOTHESIS, we do not have correlation between raw_conc and Now cast values in population
- t value = -0.52 implies we have very weak evidence in rejecting null hypothesis.
- The increase in the magnitude of raw_conc values does not increase magnitude of Now_Cast_Conc. This is also true for the reason that now cast
 is a 12 hour average of raw conc values. (Ex. raw cast value of 500 does not produce the corresponding now cast value of 500)
********************************************************************************************************************************;

* 3. H0 = There is no correlation between raw_conc and Temperature in population			
	 Ha = There is correlation between raw_conc and Temperature in population
	 		( sample correlation coefficient 'r' = 0.15%)*;

proc ttest data= hcmc_full_data h0=0 sides=2 alpha=0.05;
paired raw_conc_* Avg_Temp;
run;

* Result:
- P value less than 0.05 means that, we ACCEPT ALTERNATE HYPOTHESIS, we have correlation between raw_conc and Temperature values in population
- t value = 8.62 implies we have strong evidence in rejecting null hypothesis.
- Increase in temperature is affected with increase in raw_conc (PM 2.5 pollutant)
********************************************************************************************************************************;

* 4. H0 = There is no correlation between raw_conc and Humidity in population			
	 Ha = There is correlation between raw_conc and Humidity in population
	 		( sample correlation coefficient 'r' = 0.27%)*;

proc ttest data= hcmc_full_data h0=0 sides=2 alpha=0.05;
paired raw_conc_* Avg_relative_humidity;
run;

* Result:
- P value less than 0.05 means that, we ACCEPT ALTERNATE HYPOTHESIS, we have correlation between raw_conc and Humidity values in population
- t value = -41.77 implies we have very strong evidence in rejecting null hypothesis.
- Increase in Humidity is affected with increase in raw_conc (PM 2.5 pollutant)
********************************************************************************************************************************;

* 5. H0 = There is no correlation between raw_conc and Visibility in population			
	 Ha = There is correlation between raw_conc and Visibility in population
	 		( sample correlation coefficient 'r' = -47%)*;

proc ttest data= hcmc_full_data h0=0 sides=2 alpha=0.05;
paired raw_conc_* Avg_visibility;
run;

* Result:
- P value less than 0.05 means that, we ACCEPT ALTERNATE HYPOTHESIS, we have correlation between raw_conc and Visibility values in population
- t value = 30.22 implies we have very strong evidence in rejecting null hypothesis.
- Visibility is inversely correlated with PM 2.5 pollutant(because r=-47%). That is, higher pollution implies lesser visibility
********************************************************************************************************************************;
