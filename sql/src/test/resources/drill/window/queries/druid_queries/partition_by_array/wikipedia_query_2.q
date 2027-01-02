select
countryName, cityName, channel,
row_number() over (partition by array[1,2,3] order by countryName, cityName, channel) as c
from wikipedia
where countryName in ('Austria', 'Republic of Korea')
group by countryName, cityName, channel
